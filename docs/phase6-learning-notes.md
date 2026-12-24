# Phase 6 學習筆記與實戰報告：微結構佇列回測、Markout 逆向選擇、21 個混沌情境

> **環境快照**：Apple M3（8 Cores = 4P + 4E, ARM64 / ARMv8.6-A, macOS Darwin 27.0.0）｜計數器更新量子 ≈ **41.67 ns**｜Apple Clang（C++23, `-fno-exceptions -fno-rtti`）｜CMake + Ninja｜Verilator 5.054
>
> 線上完整版（唯一事實來源見 [`website/roadmap/phase-6.md`](../website/roadmap/phase-6.md)）：<https://cyctw.github.io/llts/roadmap/phase-6>｜全專案總結：<https://cyctw.github.io/llts/roadmap/summary>

Phase 6 把前五個階段蓋好的交易系統拿來做兩件事：**用真實的排隊與延遲重新評估策略**，以及**用生產災難去打它，看不變量會不會破**。兩件事都堅持同一個原則：不寫第二份「回測專用」或「測試專用」的交易邏輯，跑的永遠是 Phase 1–5 的那份程式碼。

---

## 一、學到的概念

### 1. 為什麼回測一定要有佇列位置

限價單掛上去之後，前面還排著別人的量。只有當前面的量被成交或撤掉，才輪到你。沒有佇列模型的回測（「價格碰到就成交」）會系統性高估被動成交，而且高估的正好是**好的成交**：價格只碰到一下又回去的那種，現實中你根本排不到。

本階段的 `QueueVenue` 把市場重播與我方訂單分開：

- 掛單時記下 `queue_ahead = 該價位當下的顯示量`；
- 有 L3（逐筆）資料時，每個成交 / 撤單都帶 order ref，比較到達戳記就知道它在我們前面還是後面（`L3_EXACT`）；
- 只有 L2（價位量）時，成交一律從隊首吃，但**撤單是在誰前面**不知道，只能假設：`FRONT`（樂觀）、`BACK`（悲觀）、`PRORATA`（按比例）。

實測（1M 步錄製、零延遲）：同一個做市策略，FRONT 6,031 筆成交 / MTM +19.4k ticks，BACK 4,858 筆 / +10.0k，L3 exact 5,476 筆 / +15.3k。**只有 L2 資料時，撤單假設本身就能讓 PnL 差一倍。**

### 2. Markout 與逆向選擇

markout(h) = `side × (mid(t + h) − 成交價)`，以 ticks/股計。被動成交的 edge（相對成交前 mid）一定是正的——你本來就掛在 mid 的有利側；重點是成交**之後** mid 往哪裡走。如果 mid 經常往對你不利的方向走（你買到之後價格下跌），表示你常被消息比你靈通的人成交，也就是逆向選擇。

本階段量了 0 / +100 µs / +1 ms / +10 ms / +100 ms / +1 s 六個 horizon，按 side × 主動/被動分組。計算是兩個指標的線性掃描（fills 與 mid 變化都已按時間排序），每筆成交約 58 ns。

### 3. 延遲怎麼翻轉結論

同一個做市策略，L3 佇列模型：

| 單向延遲 | 成交 | 主動成交比例 | +10 ms markout | MTM (ticks) |
| :--- | ---: | ---: | ---: | ---: |
| 0 | 5,476 | 0% | +0.548 | +15,344 |
| 10 µs | 5,543 | 3.4% | +0.436 | +10,330 |
| 100 µs | 7,004 | 7.0% | **−0.218** | −19,180 |
| 1 ms | 7,370 | 30.8% | **−1.158** | −75,093 |

延遲越大，報價越常在「已經被市場穿越」時才改到，成交數反而變多（被撿便宜），主動成交比例升高（改價到達時已經穿價），markout 轉負。這就是低延遲在做市上的價值：不是讓你成交更多，而是讓你**少吃壞的成交**。

### 4. 混沌工程：不變量要用節點看不到的真相來驗

最容易犯的錯是讓被測系統自己回報「我沒有在無效資料上下單」。混沌節點的每個不變量都用節點看不到的事實檢查：

| 不變量 | 用什麼驗 |
| :--- | :--- |
| 0 重複委託 | 交易所入口看到的 client order id 集合 |
| 曝險 ≤ 上限 | 交易所 drop copy 重建的部位 + 在場剩餘量（另外也檢查 OMS 帳本） |
| 不在無效資料上下單 | 下單瞬間策略的簿 vs 交易所在同一序號時的真實簿（top-5 雜湊）；交易所已發布但節點未套用的最舊訊息不得早於 `max_md_age`（真實時間） |
| 對帳一致 | quiesce 後 OMS 部位 / 現金 / 在場單數 vs drop copy |

並且至少要有一個**負向對照**：把行情閘門關掉，在同樣的丟包下讓策略照樣交易，偵測器抓到 260 筆——證明檢查不是永遠回 0。

---

## 二、21 個情境一覽

| # | 情境 | 注入方法 | 驗證重點 |
| :--- | :--- | :--- | :--- |
| S01 | 行情 A 線中斷 | A 線斷 100 ms + 2% 丟包 | B 線補洞、0 快照、不撤報價 |
| S02 | 行情雙線中斷 | A/B 同時斷 3 ms | 宣告缺口 → 快照復原、撤報價 |
| S03 | 斷號 / 重複 / 亂序 | 3% 丟包、5% 重複、30 µs 抖動 | 仲裁去重、快照、負向對照 |
| S04 | session 斷線 + 序號不一致 | 斷線時有在途單、COD、舊序號重新登入 | 重送、去重、斷線期間 0 新單、對帳後才 ARM |
| S05 | 拒單風暴 | 交易所拒絕所有新單 200 ms | 連續拒單熔斷 → STRATEGY_KILL |
| S06 | 回報延遲 / 亂序 | +2 ms、0–400 µs 抖動 | OMS 吸收亂序、曝險不超限 |
| S07 | 重複成交回報 | 同序號重複 + 新序號重送 | session 去重 + `exec_id` 去重 |
| S08 | SHM 半寫 | 寫一半 `kill -9` × 40 | 0 撕裂、epoch bump |
| S09 | 主備腦裂 | 30 次 SIGKILL / SIGSTOP 主機 | 0 重複、殭屍被 fencing |
| S10 | 磁碟滿 | `RLIMIT_FSIZE`，WAL 分段配置失敗 | fail-closed，0 筆無 WAL 的單 |
| S11 | 時鐘跳動 | 牆鐘 +10 s、−5 s | 牆鐘 vs 單調鐘偵測、故障期間 0 單 |
| S12 | 看門狗逾時 | 心跳 4.9–5.1 ms（SW + SwMock + RTL） | 恰在 > 5 ms 觸發、COD、TX 鎖 |
| S13 | 額度耗盡 + CPU/HW 同時觸發 | Phase 5 交叉壓測 | 0 超額、0 雙發 |
| S14 | 急停 + 在途單 | 400 µs 鏈路上有單時急停 | 0 新單、交易所 0 在場單 |
| S15 | 慢消費者 | 1/3 讀者睡眠、SPSC 塞滿 | 生產者不受影響、OVERRUN 偵測、不覆蓋 |
| S16–S20 | `kill -9` core / strategy / ord-gw / md-gw / journald | 真實 `llts_node` 程序樹 | 隔離策略、重播對帳、序號接續 |
| S21 | 策略卡死 | SIGSTOP | 看門狗 + quiesce 帳本一致 |

---

## 三、踩過的坑（精簡版）

1. **零延遲 Zeno 迴圈**：做市策略在零延遲下對自己報價的 ITCH 回音再改價，虛擬時間不前進。Phase 1 的同步閉環自帶一步延遲，把問題藏了起來。研究設定加 20 µs 改價間隔，回測器加「同一時刻 > 100 萬事件就 abort」。
2. **每張單只容許一筆在途異動。** 亂序成交沿新舊 ID 歸帳。第六節列出時間線、重現測試與逐筆比對結果。
3. **`L3OrderBook` 不可複製**：快照後策略的簿要與恢復後的簿一致 → 給策略的簿配一個鏡像 `GapRecoveryManager`，收到相同輸入、套相同快照，再比 top-5 雜湊。
4. **斷線注入時機**：隨便挑時間斷線，常常剛好沒有在途單；改成「`from` 之後第一個有訊息在線上的時刻」才斷，在途單遺失每次都會發生。
5. **`cmake --build --target clean` 會刪掉 Verilator 產生的 CMake 片段**，下一次建置直接失敗；回歸腳本改為刪掉整個建置目錄重新設定，順便保證每個檔案都重新編譯、每個 warning 都看得到。

---

## 四、實測數據（Release, Apple M3，原 Phase 6 效能基準）

| 項目 | 數據 |
| :--- | :--- |
| 佇列回測 L3 exact（MM、實測延遲） | **6.12 M events/s**（6.60 M ITCH msgs/s） |
| 佇列回測 L2 pro-rata | 6.17 M events/s |
| 全可見交易所回測 | 3.86 M events/s |
| Markout | 58 ns / fill |
| 混沌套件 21 情境 | Release 2.6 s；Debug(ASan+UBSan) 5.2 s；TSan 28.8 s |
| 回歸 | Debug / TSan / Release 各 31 個 CTest 目標全綠、乾淨建置 0 warning、RTL lint 0 warning |

---

## 五、限制

- 行情是合成的；佇列回測沒有市場衝擊；交易所處理時間假設為 0；延遲分佈是 M3 上的 `Lapp`。
- 混沌節點是單程序離散事件模擬；多程序情境仍在同一台機器，沒有真實網路分割。
- 磁碟滿以 `RLIMIT_FSIZE` 模擬；時鐘只注入牆鐘跳動。

全部限制與 Linux / 真實硬體的建議下一步，彙整在 [全專案總結](https://cyctw.github.io/llts/roadmap/summary)。

---

## 六、Phase 6 後續修正與驗證

2026-12-20 在 Apple M3 執行 `scripts/regression.sh`。三種組態皆從空目錄重建，以 `ctest -j8` 執行。每種組態皆通過 31/31 個測試、21/21 個混沌情境及兩次重播的 SHA-256 比對，編譯與 RTL lint 均為 0 警告。Debug（ASan + UBSan）、TSan（`halt_on_error=1`）與 Release 分別耗時 114、651 與 59 秒。

### 在途改單與舊 ID 的回報

最小重現測試 `ChainedReplaceUnderLatencyOneChangeInFlight` 使用單向 400 µs 延遲。策略在 1,000 µs 送出 A→B，1,020 µs 又想送 A→C。交易所在 1,400 µs 已撤下 A，1,420 µs 收到第二筆只能回覆 `UNKNOWN_ORDER`，而第一筆 `REPLACED` 要到 1,800 µs 才抵達策略。舊版 OMS 會第二次寫入 `pending_replace_clord_id`，覆蓋 B。混沌 S06 與 S14 的拒單風暴就來自這個時間窗。

- 每張單只允許一次在途改單或撤單。`PENDING_REPLACE` 和 `PENDING_CANCEL` 期間再次異動會在本地回傳 `THROTTLED`，不送封包、不重複預留，也不計入風控拒單。策略在後續行情重新決策，成功時使用 B，改單失敗時仍使用 A。
- 新 ID 的成交或撤單先到時，OMS 依在途請求建立後繼單，遲到的 `REPLACED` 補齊交易所編號，不能復活終態報價。11×7 表的 `REPLACED × EXECUTED` 沿替換鏈將舊 ID 的成交計入現存餘量與曝險，按 `exec_id` 去重。交易所仍按原語意拒絕已失效的 ID。
- 熔斷器移除整類撤單與 `UNKNOWN_ORDER` 的豁免，只略過 OMS 能確認為**已知終態單**的改撤單 `UNKNOWN_ORDER`，例如改單抵達前原單已全數成交。真正查無 ID 或業務拒單仍計入熔斷，S05 的 20 筆風控拒單恰好觸發一次停機。

端到端測試 `phase6_chained_replaces_under_latency_no_late_unknown_order` 使用 60,000 步、seed 11、行情與回報各 100 µs、委託 400 µs、改價間隔 20 µs。改單從 37,589 降至 2,837。指向已替換 ID 的拒單從 32,641 降至 **0**，指向已成交 ID 的拒單從 2,417 降至 **306**，全部能歸屬。兩版都是 507 筆成交，最終部位 −20。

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

### 平行 TSan 重現與修正

原版 `TSAN_OPTIONS=halt_on_error=1 ctest --test-dir build-tsan -j8 --output-on-failure` 第 3 輪出現 `kill drill: n=39 timeouts=1`，其中 ctrl 路徑只收到 19/20 次，重新 ARM 則有 40/40 次。另將原版演練八路並行跑 6 輪，48 次中有 30 次只觀察到 39 次急停，22 次行情帳本不平，兩者可能同時發生。其中一次的帳本差額為 `86988 − 7027 − 30 − 79929 = 2`。沒有 TSan 資料競態診斷。

1. **首筆急停可能被漏掉。** Stage 5 寫入 ARMED 之後，兩個 ord-gw 未必已取樣。若立刻切回 LOCKED，閘門只看見 LOCKED→LOCKED，不會記錄轉換時間。現在首筆與後續每一筆都先確認兩個閘門已觀察到 ARMED。
2. **行情帳本可能在關機時仍有差額。** 原來只停排程並等 300 ms，客戶單仍能產生 ITCH，最後一批也可能尚未入帳。現在凍結兩個來源並取得最終筆數，保持快照服務與 MoldUDP64 心跳。雙線都丟末包時，仲裁器依心跳把序號推過缺口，只計一次。輪詢時間也改取批次處理後的時戳，以免無號減法下溢。等待 `generated = forwarded + gap-declared + snapshot-skipped` 才關機，30 秒為防掛死上限，超額或逾時皆失敗。
3. **各演練分開處理排程延遲。** 每種節點測試各用獨立的 SHM 前綴與含 PID 的目錄。策略隔離演練等新一代程序就緒及批撤確認，僅該演練將心跳容限由 250 ms 調為 5 s，以免把排程延遲算作第三次故障。S21 仍用預設值驗證卡死。開迴路測試保留超過 100,000 筆訊息與 10,000 個延遲樣本的門檻，滿 2 秒後仍不足就等至達標，最多再等 30 秒。

回歸腳本預設使用核心數的一半（M3 為 4），可用 `CTEST_JOBS` 覆寫；每個節點測試自己就有約 12 個程序，在 TSan 下以 8 個工作並行時，正常程序會趕不上 250 ms 心跳而被看門狗終止。原有混沌套件保留 CTest 的 `RUN_SERIAL`，以免其他工作破壞慢讀者測試的排程假設。在八份 TSan 演練之外另開一個 CTest 程序同時跑 Release 混沌套件時，S15 曾有一個快讀者只收到 176,554 / 200,000 筆。不同的 CTest 程序不共用這個排程限制。

以下指令把同一個 TSan 執行檔註冊八次，讓 CTest 真正同時執行八份完整演練。每份 30 次，**240/240 通過**（826.80 秒）。共 9,600 次急停，無逾時，240 次開迴路結算全部為 `unexplained=0`。

```bash
d=$(mktemp -d)
for i in {1..8}; do
  printf 'add_test(drill_%s "%s/build-tsan/test_phase4_node_drills")\n' "$i" "$PWD"
done > "$d/CTestTestfile.cmake"
TSAN_OPTIONS=halt_on_error=1 ctest --test-dir "$d" -j8 --repeat until-fail:30 --output-on-failure
```

### 完整 SHA-256

下列每列依序是基準版與修正版。另列出的示範程式中間值只變更路由順序。

```text
Phase 1 demo
  fc59fed07436ee9cd59ad70720332a5622df4df445110ca27c1be6f692fbd304
  9d4ded7dce2dc0218f94da0d0ae8b22052320dc76d577dd07384a61db499da97
  routing only: 87b35a4153547dedcb7735593972de3021a90503042c9c17db63e6ad0d463260
Phase 1 MD-only 10M
  d25121d7487237083a688a03530985228067466f017fe27eb2e8b5018de717d7
  2d5c6180b966b8401eb608908e9fc7ca6a2eee111735149542a52db743b620da
Phase 4 20k A
  7789ecec426aa015e37f475001e03d45aa211bfe842c5adfabf7f09716602be4
  e74372af3c041d26bbefcd9b05fefa9aba21d5bef11aef217055aa4ca92a1bb4
Phase 4 20k B
  b6c602edf5f6528b025598877eb919b21603af4500021d4eb8b0d1ad01b1c2f2
  7ac6e298a4b4b1b08517084162eae350d6db5837d35d64dfbc683d8f26a83686
Phase 4 100k A
  8e1e68694624f0da10e902e81623457c53efea37428b34f909622f66a0a73b3f
  2c7f6ac00af4527b8b63abea4979a0deccb7f1e39f4a69f7ce887588359f208d
Phase 6 L3 400us
  514e6b34b1372e6228bcb0cc7378f51dd4f75c7a12f3f20a7005c86adc51702b
  697e1c6dd86de74cd61584f0a23f9a8220708271ba46b7262eb6bfab14555239
Phase 6 L3 60k
  f7e76ab52c431e1fe64b27299e5ce67e4291e2539dcbc0c51aea31d779681e7c
  9c0fa3f815ae5d512f4f463e1bd4f82c12624edfac78c48b326e3c5a436c1034
Phase 6 L2 50k
  19374bdc7eda589370db33913fa2fa41df296b05504d260ac7a735495c569110
  0f43fc67b9d62b9ffa9fc1c7971a4d6bca53b74dd393b9b76138a482049f3891
Phase 6 L2 200k
  159b31586266fbcd16def5ba4558e46ba63d91ccaca0fc4ccaede62f3d0f3549
  8676b92b72cd755de9caae6710579557b6ab3673ae567e79462916a5706a2549
```

### 百萬步研究矩陣

錄製雜湊維持 `ca2445199e6936feaf9e231d7f7d68d522acafed1847c28df00f6082293ca0a5`。36 組中有 11 組 MM 的委託序列改變，另外 25 組逐位元相同，包含所有 Taker。固定延遲的 6 組只改變委託序列，成交數與損益不變。實測延遲的 5 組因抽樣順序改變，成交數與損益也改變。每組依序列出委託數、成交數、舊與新 SHA-256。

```text
full measured  orders 205448 -> 83903  fills 7123 -> 6948
  2f4df7e589ceb4c0836775ddb20b0822c10646f884d90c0b622f71b5197c42d9
  b18a6bb73a793d533a6da9b065670ce26b305e497c38ecdcfc343ce01df20923
L3 measured  orders 205651 -> 83771  fills 6515 -> 6486
  9465b5a96f139350e2d331e149166d3b01a62956b490ebfabf68c5f91a1e0218
  23f7646ed511a6df5306603f9038a3f8ec24c2cf0b28b378bf75787450639971
L2-front measured  orders 206699 -> 84643  fills 7188 -> 7114
  4ddc91f118c622b4599ee3b62e772f84cf345d0d85b80fb50faa102aaae49e85
  e01bdb94578eb29d9ecb0c586b4ddd298914a337839841ed428a627a5ee052a0
L2-prorata measured  orders 205362 -> 83858  fills 6538 -> 6561
  edcaacd029d9905be9c7af7ed8076d5fe6a4b684f5275039d8d29652ba66252d
  2153ed33e080a596d74b2bdb49d5ae08318a391e6fce34e0f7a8edb6b947678f
L2-back measured  orders 205184 -> 83052  fills 5783 -> 5919
  1b163c4924a28ce7b32e010b309c7089087dd36adbdc5ad1a854fb9317cd304d
  ed5412732f6227d3a3942a2af326cf4d7cc2106c153bc21ca1911100d06dac43
full 10us  orders 145399 -> 106570  fills 6145 -> 6145
  3c55ed075ac69dc9813ad64399f818b1b32cd65a9453e2813119eeedd4b889e9
  1c56f5f0d79134a9d66b9a75d226d3f8adad6ac4949ca204f6e509df9a65132a
L3 10us  orders 145617 -> 106439  fills 5543 -> 5543
  ecec7a20c3e519b7dce4d2f51e887d6689ac702f1d83fa94671ffb5246e4b98d
  7a12716be821f172fa28b272403e69deb779009f94b18dbb6bfc700ee18a8681
full 100us  orders 394726 -> 72259  fills 7385 -> 7385
  dcbed408cbbdbe892e5f48c4fea89564508dd9d219115d7d265e8f8c05f372db
  1f6d8265d1467f3753fbe7b425ac317b32592decd89c87ba6dab7a4b0042c387
L3 100us  orders 397379 -> 72018  fills 7004 -> 7004
  380ca4ad86e068a88437fa8eb07d666b0831929447b826201e7cb7d5d172dfac
  49e04763ce3b06482783293821fa8374bd33b5d1b6d244deebb49c18018c3be3
full 1ms  orders 872507 -> 24097  fills 7517 -> 7517
  cb24c8dd015df8c28ec875e9cf9fc1dcbd0b22ae3de0de604112e54c3523b89e
  1792810df26f42174042e2ab619318be5e7f1348675bd1c9acfc852a71ae812d
L3 1ms  orders 872991 -> 24082  fills 7370 -> 7370
  88b6e8e82122391533b43b9f4c2b8691e5a4a6d1aaf0631f5fdb59742b57fcd5
  f5dcaea3abec114631e5a7a17b9ad9d92ab676198bd9e3d1c13de1523c6062e7
```
