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

### 2. 延遲 > 改價間隔時，策略會對「正在改價的單」連續改價

混沌情境 S06/S14 一開始都被「連續拒單熔斷」誤殺。追下去發現：Phase 1 做市策略只有在收到 `REPLACED` 才更新自己的 order id，而 OMS 允許對 `PENDING_REPLACE` 的單再改價。延遲 400 µs、改價間隔 20 µs 時，策略會對同一張舊單排出一串改價；第一張成功後，後面全部被交易所以 `UNKNOWN_ORDER`（too late to replace）拒絕。

- 這不是風險事件，熔斷只該數「新單 / 改價的業務拒單」，too-late 與撤單拒絕要排除（已修正並計數為 `benign_rejects`）。
- 根本修法（OMS 一張單同時只允許一個在途改價）會改變 Phase 1–5 的黃金雜湊，本階段列為**後續工作**，沒有偷改。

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
| full | 實測 | 7,123 | 5.9% | 1.033 | 0.222 | 0.001 | −0.005 | 0.076 | −6,015 |
| L3 exact | 實測 | 6,515 | 6.2% | 0.797 | 0.266 | 0.039 | −0.056 | 0.032 | −5,872 |
| L2 front | 實測 | 7,188 | 5.9% | 0.837 | 0.322 | 0.139 | 0.027 | 0.097 | −1,391 |
| L2 pro-rata | 實測 | 6,538 | 6.6% | 0.759 | 0.211 | 0.044 | −0.025 | 0.040 | −6,198 |
| L2 back | 實測 | 5,783 | 7.0% | 0.754 | 0.200 | −0.098 | −0.143 | −0.091 | −11,376 |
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
2. **佇列假設改變成交量與 PnL，但不改變方向。** 零延遲：FRONT 6,031 筆 / +19.4k，PRORATA 5,305 / +12.9k，BACK 4,858 / +10.0k；L3 exact 落在 PRORATA 與 FRONT 之間。實測延遲下 BACK 已是 −11.4k、FRONT 只有 −1.4k——**只有 L2 資料時，選樂觀或悲觀假設就決定了報告上是小虧還是大虧**。
3. **全可見交易所 ≠ 佇列回測。** full 模型有市場衝擊（我方掛單真的在 FIFO 裡、會被吃），成交數比 L3 多 11%；而 L3 佇列回測的 markout 反而略高。兩者差距本身就是「沒有市場衝擊」這個假設的代價。
4. **吃單策略對佇列假設完全不敏感**（四種佇列模型逐筆相同），只對延遲敏感：edge 從 −0.57 惡化到 −0.76。
5. **分 side 看 1 s markout 會被價格漂移淹沒**：買方 +20、賣方 −22（標準誤約 1.3），兩者相加才接近真正的 +0.5。這份合成行情在 18 秒內有方向性漂移；分組結論要看 ≤ 10 ms 或看合計。

---

## 五、混沌測試套件（21 個情境）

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

---

## 六、驗證結果（全部實際執行）

一鍵回歸 `scripts/regression.sh`（每種建置都 `rm -rf` 後乾淨重建，2026-12-20，Apple M3）：

| 建置 | 建置 / warning | CTest | 確定性重播（兩次 SHA-256） | 混沌套件 | 耗時 | 結論 |
| :--- | :--- | :--- | :--- | :--- | :--- | :--- |
| Debug (ASan+UBSan) | OK / **0** | **31/31** | 相同 `19374bdc7eda5893` | 21/21，5.2 s | 100 s | ✅ PASS |
| TSan (`halt_on_error=1`) | OK / **0** | **31/31** | 相同 `19374bdc7eda5893` | 21/21，28.8 s | 832 s | ✅ PASS |
| Release | OK / **0** | **31/31** | 相同 `159b31586266fbcd` | 21/21，2.7 s | 61 s | ✅ PASS |

> 誠實註記：第一次回歸使用 `ctest -j8` 平行執行時，TSan 建置下既有的 Phase 4 測試 `test_phase4_node_drills`（OpenLoopSoak）出現 1 筆 `unexplained`，單獨序列重跑 3/3 通過。判斷是 TSan 的 5–15× 減速加上 8 個測試搶核心，讓開迴路負載的時間預算不夠。回歸腳本因此預設序列執行（`CTEST_JOBS=1`），上表就是序列執行的結果。Debug 與 Release 的重播 SHA 不同，是因為兩者錄製長度不同（5 萬 vs 20 萬步），同一建置內的兩次重播逐位元相同。

| 驗收項目 | 結果 |
| :--- | :--- |
| 零延遲 + 全可見 = Phase 1 閉環 | MM 與 Taker 兩個策略 **SHA-256 逐位元相同** |
| 同輸入 + 同設定 → 同 SHA-256 | 測試 3 次重跑 + `bench_phase6` 每個 trial + 回歸腳本跑兩次比對：皆相同 |
| 佇列模型單元測試 | join behind、FRONT/BACK/PRORATA 撤單歸屬、trade-through、主動吃量不可重複、STP、延遲下以到達時簿撮合、FIFO 與經驗分位數、手算 markout：8/8 |
| 混沌套件 | **21/21**，含負向對照（關閘門時偵測到 260 筆無效資料下單） |
| RTL lint | `verilator --lint-only -Wall` **0 warning** |

---

## 七、實測數據（Release, Apple M3）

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

## 八、限制（如實列出）

- **行情是合成的**：錄製來自 Phase 1 合成流量產生器，不是真實交易所資料；分佈、漂移與佇列深度都不代表任何真實市場。結論是「方法與相對比較」，不是策略績效。
- **佇列回測沒有市場衝擊**：我方訂單不會讓別人改變行為；主動單吃掉的量只在我們自己的帳上記住，重播的行情不改。全可見模式有衝擊，但外生委託流仍不會對我方反應。
- 延遲分佈取自 Phase 3/4 在 M3 上的軟體時戳（`Lapp`），不是線上 `Lwire`；交易所內部處理時間假設為 0。
- **OMS 允許對 `PENDING_REPLACE` 的單再改價**：延遲大於改價間隔時會產生大量 too-late 拒單（第三節第 2 點）。修正會改變 Phase 1–5 黃金雜湊，列為後續工作。
- 混沌節點是單程序離散事件模擬（線路、時鐘、磁碟都是注入點）；多程序情境（S08、S09、S15–S21）是真正的程序與 SHM，但仍在同一台機器上，沒有真實網路分割。
- 磁碟滿以 `RLIMIT_FSIZE` 模擬（下一個分段配置失敗）；沒有測試真實檔案系統滿載或 I/O 錯誤（EIO）。
- 時鐘跳動只注入牆鐘；節點以單調鐘為準。真實系統還需要 PTP / 交易所時間戳的交叉檢查。

---

相關文件：[Phase 5 報告](/roadmap/phase-5)｜[全專案總結](/roadmap/summary)｜[各階段實測報告索引](/roadmap/reports#phase-6)｜[路線圖與量測尺規](/roadmap/phases)
