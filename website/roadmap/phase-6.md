# Phase 6 實作規格與 Apple M3 實測學習筆記

<div class="llts-badge-row">
  <span class="llts-badge">狀態：已完成 ✅</span>
  <span class="llts-badge">回測 = Phase 1 閉環（零延遲 SHA-256 逐位元相同）</span>
  <span class="llts-badge">佇列回測 6.12 M events/s</span>
  <span class="llts-badge">21 個混沌情境 21/21 自動通過</span>
</div>

> **實測環境快照**：Apple M3（8 Cores = 4P + 4E, ARM64 / ARMv8.6-A, macOS Darwin 27.0.0）｜計數器實際每 **≈41.67 ns** 才跳一次｜Apple Clang（C++23, `-fno-exceptions -fno-rtti`）｜CMake + Ninja｜Release `-O3 -mcpu=native`｜Verilator 5.054

Phase 6 回答兩個問題：

1. **這個策略在真實的排隊與延遲下還賺錢嗎？** 用同一份 Phase 1 交易程式碼（解碼、L3 簿、策略、OMS、前置風控、OUCH 樣板）跑確定性微結構回測：訂單要排在既有量後面，送出與回報都有延遲，成交後量測 mid markout。
2. **系統在生產災難下還守得住不變量嗎？** 21 個混沌情境，每個都有注入方法、預期不變量與自動判定，涵蓋行情、委託 session、交易所、程序、SHM、磁碟、時鐘、看門狗、HA 與額度。

---

## 一、新增檔案

| 類別 | 檔案 | 職責 |
| :--- | :--- | :--- |
| 錄製 | `include/llts/backtest/market_recording.hpp` | `record_synthetic_market`：Phase 1 合成流量 → `ExchangeSimulator` → 純市場 L3 ITCH 錄製（`LLTSREC6` 檔案格式 + 外生委託流 tape）；`BtTransport`、`run_closed_loop_reference`（Phase 1 閉環參考）、`ExecFillTap`、`RunDigest`。 |
| 延遲模型 | `include/llts/backtest/latency_model.hpp` | 常數 / 均勻 / 經驗分位數三種分佈；md→策略、策略→交易所、交易所→策略三條獨立 FIFO 路徑；預設集取自 Phase 3/4 實測（Phase 4 開迴路 md P50 1.0 µs / P99 29.6 µs / P99.9 479 µs，Phase 3 節點 T2T P50 44 µs / P99 84.5 µs …）。 |
| 佇列交易所 | `include/llts/backtest/queue_venue.hpp` | `QueueVenue`：市場重播不受我方影響，我方掛單排在既有量後面；`L3_EXACT`（逐筆知道誰在前面）與 `L2_LEVEL` + 撤單位置假設 `FRONT / BACK / PRORATA`；trade-through、主動單吃可見量並記住已吃量、STP（撤新單）。 |
| 全可見交易所 | `include/llts/backtest/exchange_venue.hpp` | `ExchangeVenue`：外生委託流 + 我方訂單一起進真正的 Phase 1 `ExchangeSimulator`（我方訂單有市場衝擊），作為交叉驗證基準。 |
| 回測器 | `include/llts/backtest/backtester.hpp` | 單執行緒離散事件迴圈；事件鍵 `(time, class, seq)`；訂單以**到達時**的簿撮合；Zeno 防護。 |
| Markout | `include/llts/backtest/markout.hpp` | 每筆成交 0 / +100 µs / +1 ms / +10 ms / +100 ms / +1 s 的 mid markout（整數 mid×2），依 side × 主動/被動分組，雙指標掃描 `O(F + M)`。 |
| 情境與研究 | `include/llts/backtest/scenarios.hpp`、`study.hpp`、`include/llts/strategy/imbalance_taker.hpp`、`apps/llts_backtest.cpp` | 共用預設；第二個策略（失衡吃單）；`llts_backtest record / run / study` CLI。 |
| 分析工具 | `tools/markout/markout_report.py` | 純 Python（無相依）讀 `fills.csv`，輸出 4 張 SVG 曲線圖與 markdown 摘要（± 標準誤）。 |
| 混沌 | `tests/chaos/chaos_node.hpp`、`tests/chaos/chaos_suite.cpp`、`scripts/chaos/run_chaos.sh` | 21 個情境的 `llts_chaos`，CTest `test_phase6_chaos_suite`，一鍵腳本輸出摘要表（Markdown + JSON）。 |
| 回歸 | `scripts/regression.sh` | 一個指令：Debug(ASan+UBSan) / TSan / Release 全新建置、0 warning 檢查、Phase 0–6 全部測試（含 RTL 共模擬 + lint、混沌）、確定性重播比對，輸出 `regression_summary.md`。 |
| 測試 / 基準 | `tests/test_phase6_backtest.cpp`、`benchmarks/bench_phase6.cpp` | 見第五、六節。 |

---

## 二、回測器設計

### 1. 同一份程式碼，只換時鐘與傳輸層

`Backtester<Strategy, Venue>` 內部就是 Phase 1 的 `TradingPipeline<SimulatedClock, Strategy, BtTransport>`。回測沒有另一份策略或 OMS；`BtTransport` 只把送出的 OUCH frame 交給事件迴圈並做 SHA-256。

### 2. 事件迴圈

```
class 0（交易所側）: 下一個市場事件（錄製的 ITCH datagram 或 tape op） → 我方訂單到達撮合引擎
class 1（策略側）  : 行情 datagram、成交回報到達策略
排序鍵 = (time, class, 建立序號)；三條延遲路徑都是 FIFO：arrival = max(上一筆 arrival, send + sample)
```

同一時刻交易所側先處理，表示「交易所在這一瞬間先動，策略看到的是這之後的結果」。

### 3. 佇列位置模型

| 模式 | 我方前面還剩多少量 | 適用資料 |
| :--- | :--- | :--- |
| `L3_EXACT` | 逐筆知道：每個成交/撤單都帶 order ref，比到達戳記就知道它在我們前面還是後面 | L3（ITCH） |
| `L2 FRONT` | 撤單量全部算在我們前面（樂觀） | 只有價位量 |
| `L2 PRORATA` | 撤單量按 `ahead / level` 比例算在前面 | 只有價位量 |
| `L2 BACK` | 撤單量先從我們後面扣（悲觀） | 只有價位量 |

成交量一律從隊首吃；吃到我們（或價格穿過我們 = trade-through）才成交，最多成交那麼多量。主動單吃「到達時」的可見量，已吃掉的量記在價位上不能再吃一次，但重播的市場資料不改（**佇列回測沒有市場衝擊**，這是與全可見交易所最大的差別）。

### 4. 交叉驗證：零延遲 + 全可見 = Phase 1 閉環

`ExchangeVenue` 把外生委託流與我方訂單一起送進真正的 `ExchangeSimulator`。延遲全設 0 時，回測結果必須和 Phase 1 閉環（`run_closed_loop_reference`）逐位元相同：

| 策略 | 閉環參考 | 回測器（ExchangeVenue, 0 延遲） |
| :--- | :--- | :--- |
| 做市 MM | sha `844d1885…89fa`、374 筆成交、2,870 股、部位 −10、6,230 單 | **完全相同** |
| 失衡吃單 Taker | 498 筆成交 | **完全相同** |

### 5. 決定性

同一份錄製 + 同一份設定（含隨機延遲分佈與種子）跑幾次都得到同一個 SHA-256；換延遲種子 SHA 就變。`bench_phase6` 每個 trial 都比對 SHA，回歸腳本也把「跑兩次比 SHA」當作一關。

---

## 三、踩過的坑

### 1. 零延遲下的 Zeno 迴圈

第一次交叉驗證時測試卡死。原因是做市策略在零延遲下會對**自己報價的 ITCH 回音**再改價：改價 → 回音 → 再改價，全部發生在同一個時間點，虛擬時間永遠不前進。Phase 1 的閉環是「一步市場、一步回報」的同步迴圈，等於自帶一步延遲，把問題藏起來了。處理方式：

- 研究用做市設定加 20 µs 最小改價間隔（`phase6_mm_config`）。
- 回測器與參考閉環都加「同一時刻事件數 > 100 萬就 abort」防護，寧可大聲失敗也不靜默卡住。

### 2. 在途改單與舊 ID 的回報

最小重現測試 `ChainedReplaceUnderLatencyOneChangeInFlight` 使用單向 400 µs 延遲。策略在 1,000 µs 送出 A→B，1,020 µs 又想送 A→C。交易所在 1,400 µs 已撤下 A，1,420 µs 收到第二筆只能回覆 `UNKNOWN_ORDER`，而第一筆 `REPLACED` 要到 1,800 µs 才抵達策略。舊版 OMS 會第二次寫入 `pending_replace_clord_id`，覆蓋 B。混沌 S06 與 S14 的拒單風暴就來自這個時間窗。

- 每張單只允許一次在途改單或撤單。`PENDING_REPLACE` 和 `PENDING_CANCEL` 期間再次異動會在本地回傳 `THROTTLED`，不送封包、不重複預留，也不計入風控拒單。策略在後續行情重新決策，成功時使用 B，改單失敗時仍使用 A。
- 新 ID 的成交或撤單先到時，OMS 依在途請求建立後繼單，遲到的 `REPLACED` 補齊交易所編號，不能復活終態報價。11×7 表的 `REPLACED × EXECUTED` 沿替換鏈將舊 ID 的成交計入現存餘量與曝險，按 `exec_id` 去重。交易所仍按原語意拒絕已失效的 ID。
- 熔斷器移除整類撤單與 `UNKNOWN_ORDER` 的豁免，只略過 OMS 能確認為**已知終態單**的改撤單 `UNKNOWN_ORDER`，例如改單抵達前原單已全數成交。真正查無 ID 或業務拒單仍計入熔斷，S05 的 20 筆風控拒單恰好觸發一次停機。

端到端測試 `phase6_chained_replaces_under_latency_no_late_unknown_order` 使用 60,000 步、seed 11、行情與回報各 100 µs、委託 400 µs、改價間隔 20 µs。改單從 37,589 降至 2,837。指向已替換 ID 的拒單從 32,641 降至 **0**，指向已成交 ID 的拒單從 2,417 降至 **306**，全部能歸屬。兩版都是 507 筆成交，最終部位 −20。

### 3. L3 委託簿不能複製

快照復原後要讓策略的簿與恢復後的簿一致，但 `L3OrderBook` 刻意 `= delete` 了複製。改成給策略的簿配一個**鏡像 GapRecoveryManager**：簿失效期間收到的每個 datagram 同時餵兩邊，快照也同時套兩邊，最後比較 top-5 雜湊。

### 4. 驗證「下單時資料有效」不能拿節點自己的判斷來驗

如果用節點自己的 `is_book_valid()` 判斷，等於自己考自己。混沌節點改用兩個節點看不到的事實：

- 下單瞬間，策略的簿必須與「交易所在同一序號時的真實簿」top-5 雜湊相同；
- 交易所已發布、但節點還沒套用的訊息，不能早於 `max_md_age`（以真實時間計，不受節點時鐘跳動影響）。

再加一個**負向對照**：關掉行情閘門（策略在缺口上照樣交易），偵測器在同一組故障下抓到 **260 筆**無效資料下單，證明它不是永遠回 0 的空檢查。

### 5. 斷線時在途的委託

session 斷線若剛好沒有在途訊息，情境就沒測到「在途單遺失」。注入改成「`from` 之後第一個有訊息在線上的時刻才斷線」，S04 每次都有在途委託遺失，靠 COD + 重新登入重送 + 狀態查詢收尾。

---

## 四、Markout 與逆向選擇

`llts_backtest study` 在 1,000,000 步錄製上跑完整矩陣（1,299,839 個 tape op → 1,170,569 個 ITCH datagram / 1,263,157 則訊息，18.1 秒市場時間，錄製 sha `ca244519…a0a5`）：2 個策略 × {零延遲, 實測延遲} × 5 種交易所模型，再加 1 µs / 10 µs / 100 µs / 1 ms 延遲掃描。單位是 ticks/股，markout = `side × (mid(t+h) − 成交價)`。

![MM markout vs queue model, zero latency](/phase6/mm_markout_queue_zero.svg)

![MM markout vs queue model, measured latency](/phase6/mm_markout_queue_measured.svg)

![MM markout vs one-way latency](/phase6/mm_markout_latency.svg)

![Markout by liquidity](/phase6/markout_by_liquidity.svg)

### 做市策略（MM）

| 交易所模型 | 延遲 | 成交 | 主動% | edge | +1 ms | +10 ms | +100 ms | +1 s | MTM (ticks) |
| :--- | :--- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| full（有衝擊） | 0 | 6,067 | 0.0% | 1.324 | 0.559 | 0.429 | 0.434 | 0.495 | +12,821 |
| L3 exact | 0 | 5,476 | 0.0% | 1.100 | 0.600 | 0.548 | 0.556 | 0.614 | +15,344 |
| L2 front | 0 | 6,031 | 0.0% | 1.125 | 0.649 | 0.593 | 0.605 | 0.649 | +19,367 |
| L2 pro-rata | 0 | 5,305 | 0.0% | 1.072 | 0.576 | 0.514 | 0.503 | 0.577 | +12,884 |
| L2 back | 0 | 4,858 | 0.0% | 1.064 | 0.551 | 0.462 | 0.445 | 0.556 | +10,002 |
| full | 實測 | 6,948 | 5.9% | 1.036 | 0.239 | −0.015 | −0.057 | 0.016 | −6,124 |
| L3 exact | 實測 | 6,486 | 6.4% | 0.800 | 0.262 | 0.028 | −0.014 | 0.029 | −6,049 |
| L2 front | 實測 | 7,114 | 5.6% | 0.851 | 0.351 | 0.195 | 0.159 | 0.142 | +2,382 |
| L2 pro-rata | 實測 | 6,561 | 6.5% | 0.775 | 0.235 | −0.044 | −0.073 | −0.046 | −7,883 |
| L2 back | 實測 | 5,919 | 6.8% | 0.760 | 0.225 | 0.065 | −0.041 | 0.085 | −5,013 |
| L3 exact | 1 µs | 5,480 | 0.9% | 1.078 | 0.599 | 0.507 | 0.542 | 0.591 | +14,952 |
| L3 exact | 10 µs | 5,543 | 3.4% | 1.016 | 0.561 | 0.436 | 0.442 | 0.461 | +10,330 |
| L3 exact | 100 µs | 7,004 | 7.0% | 0.681 | 0.082 | −0.218 | −0.258 | −0.248 | −19,180 |
| L3 exact | 1 ms | 7,370 | 30.8% | 0.037 | −0.658 | −1.158 | −1.061 | −0.866 | −75,093 |

### 失衡吃單（Taker，100% 主動）

| 交易所模型 | 延遲 | 成交 | edge | +1 ms | +10 ms | +100 ms | +1 s | MTM |
| :--- | :--- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| full | 0 | 8,285 | −0.575 | −0.441 | −0.535 | −0.768 | −0.582 | −53,737 |
| L3 / L2 ×3（四者相同） | 0 | 7,861 | −0.574 | −0.456 | −0.548 | −0.900 | −0.557 | −55,272 |
| full | 實測 | 6,435 | −0.714 | −0.607 | −0.734 | −0.879 | −0.733 | −47,123 |
| L3 / L2 ×3 | 實測 | 6,024 | −0.715 | −0.625 | −0.712 | −1.081 | −0.960 | −56,339 |
| L3 | 1 ms | 4,157 | −0.764 | −1.115 | −1.316 | −1.597 | −1.026 | −61,246 |

### 結論（延遲與佇列假設怎麼改變答案）

1. **延遲會把做市的結論翻號。** 零延遲下 MM 每股 +0.5～0.6 ticks（1 s），10 µs 仍為正；100 µs 起 10 ms markout 變負（−0.22），1 ms 時 −1.16、MTM −75k ticks。原因是報價改不動：延遲越大，越多成交發生在「舊報價被市場穿越」的時刻（逆向選擇），而且主動成交比例從 0% 升到 31%（改價到達時已經穿價）。
2. **佇列假設可能改變損益方向。** 零延遲時 FRONT、PRORATA、BACK 分別為 +19.4k、+12.9k、+10.0k ticks。改單互斥後重跑實測延遲，FRONT 為 +2,382，PRORATA 為 −7,883，BACK 為 −5,013。只有 L2 資料時應一併報告三種假設。
3. **全可見交易所 ≠ 佇列回測。** full 模型有市場衝擊（我方掛單真的在 FIFO 裡、會被吃），零延遲時成交數比 L3 多 11%，實測延遲下多 7%。這兩種延遲下，L3 的 1 s markout 都略高。兩者差距本身就是「沒有市場衝擊」這個假設的代價。
4. **吃單策略對佇列假設完全不敏感**（四種佇列模型逐筆相同），只對延遲敏感：edge 從 −0.57 惡化到 −0.76。
5. **分 side 看 1 s markout 會被價格漂移淹沒**：買方 +20、賣方 −22（標準誤約 1.3），兩者相加才接近真正的 +0.5。這份合成行情在 18 秒內有方向性漂移；分組結論要看 ≤ 10 ms 或看合計。

---

## 五、混沌測試套件（21 個情境 + 4 個節點移植）

一鍵執行：`scripts/chaos/run_chaos.sh`（或 `ctest -R chaos`），輸出 `chaos_summary.md` / `chaos_summary.json`。in-process 情境用的是**真正的元件**：`AbFeedArbiter`、`GapRecoveryManager`、`TradingPipeline`（MM 策略 + OMS + 前置風控）、`InlinePreTradeRisk` 出口閘門、`IntradayRiskMonitor`、`MmapSegmentedJournal(StrictWal)`、`ExchangeSimulator`（含 COD 與 drop copy）。故障只從線路、時鐘、磁碟、交易所端注入。

**共同不變量**（S01–S07、S10、S11、S14 每個都檢查）：

- 交易所端 `0` 筆重複 client order id；
- 曝險 ≤ 上限：OMS 帳本（每一步，含在途）與交易所 drop copy（部位 + 在場剩餘量）兩邊各自檢查；
- `0` 筆在無效資料上下單（見第三節第 4 點，含負向對照）；
- quiesce 後 OMS 部位 / 現金 / 在場單數 = 交易所真相；最終簿 = 交易所簿。

| # | 情境 | 注入 | 預期不變量（除共同項外） | 結果 |
| :--- | :--- | :--- | :--- | :---: |
| S01 | 行情 A 線中斷 | A 線斷 100 ms + 其餘時間 2% 隨機丟包 | B 線補齊每個洞、0 快照、不撤報價 | ✅ |
| S02 | 行情雙線同時中斷 | A、B 同時斷 3 ms | 宣告缺口 → 快照復原、期間撤報價、復原後簿 = 真相 | ✅ |
| S03 | 行情斷號 / 重複 / 亂序 | 每線 3% 丟包、5% 重複、30 µs 抖動 | 重複被仲裁吸收、雙線同丟 → 快照（51 次）、負向對照被抓 | ✅ |
| S04 | 委託 session 斷線 + 序號不一致 | TCP 斷 30 ms（有在途單）、交易所 COD、以舊序號（−5）重新登入 | 重送補齊、session 去重、斷線期間 0 新單、重新 ARM 前對帳乾淨 | ✅ |
| S05 | 拒單風暴 | 交易所拒絕所有新單/改單 200 ms | 連續拒單熔斷 → STRATEGY_KILL、風暴中下單 ≤ 2× 門檻、熔斷後 0 單 | ✅ |
| S06 | 回報延遲 / 亂序 | +2 ms 延遲與 0–400 µs 抖動，持續 250 ms | OMS 吸收亂序（out-of-order 事件 > 0）、曝險不超限 | ✅ |
| S07 | 重複成交回報 | 5% 線路重複（同序號）+ 2% 交易所以新序號重送 | session 序號去重 + OMS `exec_id` 去重、部位精確 | ✅ |
| S08 | SHM 生產者半寫 | 40 輪在寫一半時 `kill -9` 生產者 | 消費端 0 撕裂、未提交槽清除、epoch 每輪 +1 | ✅ |
| S09 | 主備腦裂 | 30 次 SIGKILL / SIGSTOP 主機，殭屍醒來繼續送單 | 0 重複、0 遺失、0 epoch 倒退、殭屍單被 fencing 擋下 | ✅ |
| S10 | 磁碟滿 / Journal 寫入失敗 | `RLIMIT_FSIZE` 讓下一個 WAL 分段配置失敗 | fail-closed：0 筆無 WAL 的單上線、失敗前每單都有 WAL | ✅ |
| S11 | 時鐘跳動 | 牆鐘 +10 s、之後 −5 s（單調時鐘不動） | 兩次都偵測到（牆鐘 vs 單調鐘）、故障期間 0 單 | ✅ |
| S12 | 看門狗逾時（SW + HAL + RTL） | 心跳間隔 4.9–5.1 ms | 恰在 > 5 ms 觸發、COD、TX 鎖住、每次一筆稽核；SwMock 與 Verilator RTL 都測 | ✅ |
| S13 | 額度耗盡 + CPU/HW 同時觸發 | Phase 5 交叉壓測、max_pos 40、posted-write 延遲 | 0 超額、0 雙發、0 重複；SwMock 與 RTL 結果相同 | ✅ |
| S14 | 急停時有在途單 | 400 µs 委託鏈路上有單時操作員急停 | 急停後 0 新單、在途單到場後被撤、交易所 0 在場單 | ✅ |
| S15 | 慢消費者反壓 | 3 個 SHM 讀者中 1 個定期睡眠；SPSC 塞滿 | 生產者不被拖慢（publish P99.9 < 50 µs）、慢者偵測 OVERRUN 並重同步、SPSC 拒寫不覆蓋 | ✅ |
| S16 | `kill -9` core | SIGKILL 交易核心 | Journal 重播 + 對帳後重新 ARM、session 不斷、LOCKED 期間 0 新單 | ✅ |
| S17 | `kill -9` strategy | SIGKILL 策略 0 | 只批撤該策略、他策略持續交易 | ✅ |
| S18 | `kill -9` ord-gw | SIGKILL FIX 委託閘道 | 重新登入、序號接續不重用 | ✅ |
| S19 | `kill -9` md-gw | SIGKILL 行情閘道 | 快照重同步、行情恢復 | ✅ |
| S20 | `kill -9` journald | SIGKILL journal 程序 | 重啟、交易不受影響 | ✅ |
| S21 | 策略卡死 | SIGSTOP 策略 1 | 看門狗偵測 + 重啟 + 批撤；最後 quiesce：core 部位 = 交易所淨成交、全程 0 重複單 | ✅ |

**結果**：Release / Debug(ASan+UBSan) / TSan 三種建置皆 **21/21 通過**（見第六節）。

### 移植至真實 `llts_node`（組 C 決策 8）

S04、S05、S10、S14 原本只在 in-process `ChaosNode` 驗證。組 C 決策 8 另以同一支 `llts_chaos` 對真實多程序 `llts_node` 執行這四個情境（原 in-process 版本保留），套件共 **25 個情境**。節點側的故障注入全部經 `NodeControl` 觸發，正常執行時預設關閉，黃金雜湊不變。

| # | 情境 | 注入（節點） | 預期不變量 | 結果 |
| :--- | :--- | :--- | :--- | :---: |
| S04N | 委託 session 斷線 | `fault_session_drop_ms[0] = 30`：venue 0 OUCH session 斷 30 ms；交易所 COD（撤單不經死 session，只走 drop copy）；斷線前剛寫出的訊息在死鏈路上遺失 | 斷線期間 0 則訊息到達交易所；重新登入後 core 自動對該場所三方對帳、0 unknown；0 重複單；交易恢復 | ✅ |
| S05N | 拒單風暴 | `--reject-breaker 20`；交易所拒絕每筆新單，直到熔斷觸發（上限 3 s，與建置速度無關） | 連續拒單熔斷 → STRATEGY_KILL（kill 旗標 + 批撤）、被熔斷策略之後 0 筆被接受（各策略觸發前送往 venue 0 的單數取決於路由，故不限制總拒單數）；操作員以 `llts_node ctl <tag> arm --strategy N` 恢復；重播 OK | ✅ |
| S10N | 磁碟滿 | journald 執行中把 `RLIMIT_FSIZE` 降為 1 byte 並立即配置下一個 WAL 分段（`MmapSegmentedJournal::roll`），配置失敗 | journal fault 鎖存、fail-closed（離開 `ARMED`）、之後線上 0 新單（ord-gw 出口閘門拒絕）、不自動重新武裝；重播判定 `INCOMPLETE`（不會是錯的歷史） | ✅ |
| S14N | 急停時有在途單 | `llts_node ctl <tag> estop`（OOB kill + 經 ctrl 的 `CANCEL_ALL`） | 急停後 0 新單、兩個交易所 0 在場單、core 歸零；`oob-reset` + `arm` 後交易恢復 | ✅ |

節點實作要點：

- **連續拒單熔斷**是 `TradingCore` 依（策略, venue）分別計數（`max_consecutive_rejects`），同一 venue 收到 ACK 或成交即歸零；另一個健康 venue 的 ACK 不會掩蓋單一 venue 的拒單風暴。門檻以 `UPDATE_PARAM` 控制紀錄寫入 WAL，重播、快照與熱備接管看到的值與現場 core 相同。
- **session 回來後的對帳**由 core 觸發：偵測到 `session_drops[v]` 變化且 session 已恢復時，對該場所發起 `RECONCILE_REQUEST`，COD 撤掉與遺失在途的委託由三方對帳收斂。
- **分段配置失敗不留殘檔**：`MmapSegmentedJournal` 在 exclusive 模式下新分段 `ftruncate`／`mmap` 失敗時刪除剛建立的檔案，磁碟滿後的 capture 是較短但完整的前綴。
- **情境順序**：S05N、S10N 各自啟動並關閉專屬節點，排在共用節點的第一個情境（S04N）之前，避免小型 CI 執行器上同時跑兩個節點（TSan 下互相拖慢、策略心跳逾時）。
- **未移植的部分**：in-process S04 的「以舊序號（−5）重新登入」。節點的 OUCH session 走 SHM 管道、沒有 session 序號；FIX 序號在閘道重啟後接續由 S18 覆蓋。

---

## 六、驗證結果（全部實際執行）

2026-12-20 在 Apple M3 執行 `scripts/regression.sh`。每種組態都從空目錄重建，使用 `ctest -j8`。

| 建置 | 建置 / warning | CTest | 確定性重播（兩次 SHA-256） | 混沌套件 | 耗時 | 結論 |
| :--- | :--- | :--- | :--- | :--- | :--- | :--- |
| Debug (ASan+UBSan) | OK / **0** | **31/31** | 相同 `0f43fc67b9d62b9f` | 21/21，6.5 s | 114 s | ✅ PASS |
| TSan (`halt_on_error=1`) | OK / **0** | **31/31** | 相同 `0f43fc67b9d62b9f` | 21/21，37.0 s | 651 s | ✅ PASS |
| Release | OK / **0** | **31/31** | 相同 `8676b92b72cd755d` | 21/21，3.4 s | 59 s | ✅ PASS |

Debug 與 TSan 使用 50,000 步，Release 使用 200,000 步。每一組都將兩次重播結果與完整黃金值比對。

| 驗收項目 | 結果 |
| :--- | :--- |
| 零延遲 + 全可見 = Phase 1 閉環 | MM 與 Taker 兩個策略 **SHA-256 逐位元相同** |
| 同輸入 + 同設定 → 同 SHA-256 | 測試 3 次重跑 + `bench_phase6` 每個 trial + 回歸腳本跑兩次比對：皆相同 |
| 回測測試 | **9/9**，涵蓋錄製、閉環與重播、連續改單、排隊與撤單歸屬、trade-through、主動吃量、STP、到場撮合、FIFO 與經驗分位數、手算 markout |
| 混沌套件 | **21/21**，含負向對照（關閘門時偵測到 260 筆無效資料下單） |
| RTL lint | `verilator --lint-only -Wall` **0 warning** |

### 事件差分與 SHA-256

以 `c4c784e` 為基準，在相同輸入、種子和模擬時鐘下記錄發出的 OUCH 指令與交易所回報。另建一個只在舊 OMS 增加在途互斥的對照版。兩組 20,000 步閉環與四組佇列回測中，對照版與完整修正版的逐筆紀錄完全相同。百萬步研究矩陣也比對了這兩版與一次重跑，36 組 SHA-256 與所有非計時指標一致，成交檔逐位元相同。以 400 µs 測例為例，第一個差異在第 5 筆，舊版於 1,225,201 ns 再次要求把 ID 尾碼 1 換成 5，當時 1→3 仍在途。新版沒有送這筆。下表列雜湊前 16 碼。

| 工作負載 | 原 SHA-256 | 新 SHA-256 | 差異來源 |
| :--- | :--- | :--- | :--- |
| Phase 1 示範程式 | `fc59fed07436ee9c` | `9d4ded7dce2dc021` | 移除連續改單後，原即時路由在第 70 步輪詢超過 100,000 次，時間仍停在 1,036,500 ns。改為每步排空輸入後才路由。只改路由的舊 OMS 為 `87b35a4153547ded`，委託量依序為 3,120 → 2,357 → 1,241，Live 與 Replay 一致。 |
| Phase 1 純行情 10M | `d25121d748723708` | `2d5c6180b966b840` | 沒有回報，993,250 筆降為 2 筆新單與 2 筆改單，另 993,246 次異動留在本地。 |
| Phase 4 20k，seed A | `7789ecec426aa015` | `e74372af3c041d26` | 改單 9,958 → 5,182，拒單 5,410 → 130。dry_run 與傳輸測試共用。 |
| Phase 4 20k，seed B | `b6c602edf5f6528b` | `7ac6e298a4b4b1b0` | 改單 10,534 → 5,050，拒單 5,840 → 150。 |
| Phase 4 100k，seed A | `8e1e68694624f0da` | `2c7f6ac00af4527b` | Sparse Burst 錄製的委託由 50,683 降至 27,273。 |
| Phase 6 L3，400 µs | `514e6b34b1372e62` | `697e1c6dd86de74c` | 委託 37,981 → 3,229，拒單 35,058 → 306。 |
| Phase 6 L3，實測 60k | `f7e76ab52c431e1f` | `9c0fa3f815ae5d51` | 委託 12,084 → 4,896，拒單 7,336 → 145，成交 384 → 360。 |
| 回歸 L2 pro-rata，50k | `19374bdc7eda5893` | `0f43fc67b9d62b9f` | 委託 10,261 → 4,203，拒單 6,190 → 117，成交 336 → 326。 |
| 回歸 L2 pro-rata，200k | `159b31586266fbcd` | `8676b92b72cd755d` | 委託 40,765 → 16,657，拒單 24,726 → 462，成交 1,301 → 1,353。 |

A、B 分別是 `0x9E3779B97F4A7C15` 與 `0x12345678`。固定延遲下移除多餘封包主要改變傳送序列。實測分佈按封包抽樣，少送一筆會改變後續延遲取樣，連帶改變到場時間、成交與部位。Phase 6 零延遲閉環仍為 `844d188532e19a74`。Phase 5 使用獨立的硬體測試向量，含 RTL 的 TX 與 audit 仍為 `64c00028e2688a58`、`b72e3de7a7103795`。混沌套件以不變量判定，沒有固定 SHA。S06 改單 23,496 → 4,978，S14 改單 8,744 → 550，兩者最終帳本均與交易所一致。

[完整雜湊與 36 組研究結果差分](https://github.com/CyCTW/llts/blob/main/docs/phase6-learning-notes.md)

### 平行 TSan 重現與修正

原版 `TSAN_OPTIONS=halt_on_error=1 ctest --test-dir build-tsan -j8 --output-on-failure` 第 3 輪出現 `kill drill: n=39 timeouts=1`，其中 ctrl 路徑只收到 19/20 次，重新 ARM 則有 40/40 次。另將原版演練八路並行跑 6 輪，48 次中有 30 次只觀察到 39 次急停，22 次行情帳本不平，兩者可能同時發生。其中一次的帳本差額為 `86988 − 7027 − 30 − 79929 = 2`。沒有 TSan 資料競態診斷。

1. **首筆急停可能被漏掉。** Stage 5 寫入 ARMED 之後，兩個 ord-gw 未必已取樣。若立刻切回 LOCKED，閘門只看見 LOCKED→LOCKED，不會記錄轉換時間。現在首筆與後續每一筆都先確認兩個閘門已觀察到 ARMED。
2. **行情帳本可能在關機時仍有差額。** 原來只停排程並等 300 ms，客戶單仍能產生 ITCH，最後一批也可能尚未入帳。現在凍結兩個來源並取得最終筆數，保持快照服務與 MoldUDP64 心跳。雙線都丟末包時，仲裁器依心跳把序號推過缺口，只計一次。輪詢時間也改取批次處理後的時戳，以免無號減法下溢。等待 `generated = forwarded + gap-declared + snapshot-skipped` 才關機，30 秒為防掛死上限，超額或逾時皆失敗。
3. **各演練分開處理排程延遲。** 每種節點測試各用獨立的 SHM 前綴與含 PID 的目錄。策略隔離演練等新一代程序就緒及批撤確認，僅該演練將心跳容限由 250 ms 調為 5 s，以免把排程延遲算作第三次故障。S21 仍用預設值驗證卡死。開迴路測試保留超過 100,000 筆訊息與 10,000 個延遲樣本的門檻，滿 2 秒後仍不足就等至達標，最多再等 30 秒。

回歸腳本預設使用核心數（M3 為 8），可用 `CTEST_JOBS` 覆寫。原有混沌套件保留 CTest 的 `RUN_SERIAL`，以免其他工作破壞慢讀者測試的排程假設。在八份 TSan 演練之外另開一個 CTest 程序同時跑 Release 混沌套件時，S15 曾有一個快讀者只收到 176,554 / 200,000 筆。不同的 CTest 程序不共用這個排程限制。

以下指令把同一個 TSan 執行檔註冊八次，讓 CTest 真正同時執行八份完整演練。每份 30 次，**240/240 通過**（826.80 秒）。共 9,600 次急停，無逾時，240 次開迴路結算全部為 `unexplained=0`。

```bash
d=$(mktemp -d)
for i in {1..8}; do
  printf 'add_test(drill_%s "%s/build-tsan/test_phase4_node_drills")\n' "$i" "$PWD"
done > "$d/CTestTestfile.cmake"
TSAN_OPTIONS=halt_on_error=1 ctest --test-dir "$d" -j8 --repeat until-fail:30 --output-on-failure
```

---

## 七、實測數據（Release, Apple M3，原 Phase 6 效能基準）

> 全部批次計時（整段回測 / 數千次 markout），取 5 次中位數；單次量測時間都遠大於 41.67 ns tick。

| 項目 | 數據 |
| :--- | :--- |
| 錄製（合成流量 → 交易所 → ITCH） | 8.56 M tape ops/s |
| **佇列回測 L3 exact**（MM、實測延遲分佈） | **6.12 M market events/s**（6.60 M ITCH msgs/s） |
| 佇列回測 L2 pro-rata | 6.17 M events/s（6.65 M ITCH msgs/s） |
| 全可見交易所回測（ExchangeSimulator 重播） | 3.86 M events/s（4.17 M ITCH msgs/s） |
| Markout（6 個 horizon + 分組摘要） | **58 ns / fill**（9.7 ns / fill-horizon） |
| 混沌節點（1 s 市場、雙線丟包 + 重複 + 抖動） | 0.072 s、1.99 M 模擬事件/s |
| **混沌套件全部 21 個情境**（含多程序與 RTL） | **2.6 s**（Release）；Debug(ASan+UBSan) 5.2 s、TSan 28.8 s |

`llts_backtest study` 的完整矩陣（36 次回測，每次 1.17 M datagram）約 7 秒。佇列回測達到路線圖「單核 > 500 萬 events/s」的門檻；全可見模式因為每個 tape op 都要真的跑撮合引擎，較慢。

---

## 七之一、組 C 單一核心後的黃金雜湊 {#group-c-golden}

組 C 決議 1（回測與實盤共用 `core::TradingCore`）與決議 2（節點多策略容器 + 原生 REPLACE）合併後，重新跑完整回歸。**所有黃金雜湊與統一前完全相同**（舊值 = 新值）：

| 黃金 | 舊值 | 新值 | 說明 |
| :--- | :--- | :--- | :--- |
| 回歸 L2 pro-rata 200k（Release） | `8676b92b72cd755de9caae6710579557b6ab3673ae567e79462916a5706a2549` | 不變 | `scripts/regression.sh` |
| 回歸 L2 pro-rata 200k（Debug / TSan） | `0f43fc67b9d62b9ffa9fc1c7971a4d6bca53b74dd393b9b76138a482049f3891` | 不變 | `scripts/regression.sh` |
| Phase 6 研究矩陣 A | `9c0fa3f815ae5d512f4f463e1bd4f82c12624edfac78c48b326e3c5a436c1034` | 不變 | `tests/test_phase6_backtest.cpp` |
| Phase 6 研究矩陣 B | `697e1c6dd86de74cd61584f0a23f9a8220708271ba46b7262eb6bfab14555239` | 不變 | `tests/test_phase6_backtest.cpp` |
| 管線重播 | `2d5c6180b966b8401eb608908e9fc7ca6a2eee111735149542a52db743b620da` | 不變 | `tests/test_pipeline_replay_and_sockets.cpp` |
| Phase 4 microopt seed A / B | `e74372af…1bb4` / `6e520f50…1eba` | 不變 | `tests/test_phase4_microopt_equivalence.cpp` |
| `SCHEMA_HASH` | `0x9EE341A8130E9FAB` | **`0xDD8FB5DC034BDAFD`** | 見下 |

**`SCHEMA_HASH` 變動原因**：節點原生 REPLACE 需要新的 canonical 列舉值，`schema/canonical_events.yaml` 新增 `ExecType::REPLACED = 8`、`OrderStatus::PENDING_REPLACE = 9` 與 `RejectReason::INVALID_ACTION = 13`，重新產生 C++ / Python / SystemVerilog 綁定後雜湊改變。語意：`REPLACED` 以原始 `clord` 為鍵、`exec_id` 帶後繼 `clord`、`qty` 為新總量；改單被拒以原始單的 `CANCEL_REJECTED` 回報。所有 SHM ring 在掛載時都會比對 `SCHEMA_HASH`，因此新舊版本的程序無法混用同一組 SHM —— 這是預期行為。

雜湊不變的原因：統一後的管線在既有工作負載上做出與舊 `OrderStateMachine` 完全相同的委託序列；語意差異（core 拒單改為非同步、MARKET 轉保護價 IOC）只影響錯誤路徑上的**回報時機**，不影響黃金所雜湊的線上訊框。10M 重播測試改以宿主統計 `changes_throttled == 993,246` 檢查改撤節流計數。

## 八、限制（如實列出）

- **行情是合成的**：錄製來自 Phase 1 合成流量產生器，不是真實交易所資料；分佈、漂移與佇列深度都不代表任何真實市場。結論是「方法與相對比較」，不是策略績效。
- **佇列回測沒有市場衝擊**：我方訂單不會讓別人改變行為；主動單吃掉的量只在我們自己的帳上記住，重播的行情不改。全可見模式有衝擊，但外生委託流仍不會對我方反應。
- 延遲分佈取自 Phase 3/4 在 M3 上的軟體時戳（`Lapp`），不是線上 `Lwire`；交易所內部處理時間假設為 0。
- 混沌節點是單程序離散事件模擬（線路、時鐘、磁碟都是注入點）；多程序情境（S08、S09、S15–S21）是真正的程序與 SHM，但仍在同一台機器上，沒有真實網路分割。
- 磁碟滿以 `RLIMIT_FSIZE` 模擬（下一個分段配置失敗）；沒有測試真實檔案系統滿載或 I/O 錯誤（EIO）。
- 時鐘跳動只注入牆鐘；節點以單調鐘為準。真實系統還需要 PTP / 交易所時間戳的交叉檢查。

---

相關文件：[Phase 5 報告](/roadmap/phase-5)｜[全專案總結](/roadmap/summary)｜[各階段實測報告索引](/roadmap/reports#phase-6)｜[路線圖與量測尺規](/roadmap/phases)
