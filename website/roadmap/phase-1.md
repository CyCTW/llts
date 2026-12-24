# Phase 1 實作規格與 Apple M3 實測學習筆記

<div class="llts-badge-row">
  <span class="llts-badge">狀態：已完成 ✅</span>
  <span class="llts-badge">Apple M3 · ARM64 / ARMv8.6-A</span>
  <span class="llts-badge">Lapp Tick-to-Trade P50 = 83 ns</span>
  <span class="llts-badge">1,000 萬筆 100% 一致 · 0 Heap Alloc</span>
</div>

> **實測環境快照**：Apple M3（8 Cores, ARM64 / ARMv8.6-A, macOS Darwin 27.0.0）｜OS Page Size = **16,384 B (16 KB)**｜L1/L2 Cache Line = **128 B**｜`cntfrq_el0` = **1,000,000,000 Hz (1 GHz)**｜編譯器：Apple Clang 21.0.0（C++23, `-fno-exceptions -fno-rtti`）｜建置：CMake 3.30.1 + Ninja

本章系統整理 **Phase 1（最小交易閉環 MVP）** 的完整實作規格、二進位網路協定編解碼、`O(1)` L3 委託簿記憶體結構、高擬真交易所模擬器、64-bit `ClientOrderId` 與表驅動亂序容錯 OMS、確定性重播驗證，以及於 Apple M3 上實測抓出的**三大底層效能與事件溯源實戰發現**。

---

## 一、Phase 1 新增模組總覽

Phase 1 完全建構於 Phase 0 地基（`HardwareClock`/`SimulatedClock`、`FixedPointPrice`、`SlabObjectPool`、`AllocationGuard`、`LatencyHistogram`、`BookView` 與 `canonical_events.hpp`）之上，未更動既有 Schema 雜湊（`0x37A4B33CBD514DA8`），並維持全專案 `-fno-exceptions -fno-rtti` 與 **0 編譯警告**：

| 模組分類 | 關鍵檔案 | 核心職責與工程特性 |
| :--- | :--- | :--- |
| **位元序與完整性雜湊** | `include/llts/common/endian.hpp`<br>`include/llts/common/sha256.hpp` | Strict-aliasing / 未對齊安全 Big-Endian `load_be*`/`store_be*`（含 ITCH 48-bit 時戳）、IEEE CRC32 與零依賴 FIPS 180-4 SHA-256 增量雜湊器。 |
| **行情協定 Codec** | `include/llts/md/itch_codec.hpp`<br>`include/llts/md/moldudp64_codec.hpp` | MoldUDP64 20B 外框（Heartbeat/EOS、雙階段邊界驗證、自動注入 `FLAG_BATCH_CONT` / `FLAG_END_OF_PACKET` 防 Torn Book）與 ITCH 5.0 風格 8 類訊息（含五檔整包快照直轉 256B `MarketBook5Snapshot`）。 |
| **下單協定 Codec** | `include/llts/exec/soupbintcp_codec.hpp`<br>`include/llts/exec/ouch_codec.hpp` | SoupBinTCP 零配置拆黏包串流解析器 `SoupBinTcpStreamParser`、OUCH 5.0 進/出站 8 類訊息，以及 **`OuchEnterOrderTemplate` 預組裝樣板**（發單僅覆寫 4 個固定偏移欄位）。 |
| **`O(1)` L3 委託簿** | `include/llts/md/l3_order_book.hpp`<br>`include/llts/md/reference_order_book.hpp` | 100% 預分配零配置：無墓碑開放定址雜湊表 + `SlabObjectPool` 侵入式雙向鏈表 + 兩層 64-bit 階層位元圖價梯（4,096 ticks）+ 自動原地重定錨；附 `std::map` 黃金參考簿做 1,000 萬筆差分驗證。 |
| **高擬真交易所模擬器** | `include/llts/sim/exchange_simulator.hpp`<br>`apps/exchange_sim_demo.cpp` | 完整 FIFO 撮合引擎（Limit / Market / IOC / FOK / Post-Only GTX / Cancel / Replace 時間優先規則 / STP Cancel Newest & Oldest）、自動產出 ITCH/MoldUDP64 與 OUCH/SoupBinTCP、內建合成背景造市流與延遲丟包管線。 |
| **ClOrdID、OMS 與策略管線** | `include/llts/exec/order_id_codec.hpp`<br>`include/llts/exec/order_state_machine.hpp`<br>`include/llts/strategy/market_maker_mvp.hpp`<br>`include/llts/core/trading_pipeline.hpp` | 64-bit 位元封裝 `OrderIdCodec`、11×7 表驅動亂序容錯 OMS + Pre-trade 風控（Kill Flag / Collar / `__int128` Notional / 最壞在途曝險）、零 `virtual` `StrategyConcept` 庫存偏置做市策略，以及 `InMemoryWireTransport` & `PosixLoopbackTransport`（真實非阻塞 UDP+TCP）。 |
| **事件日誌與確定性重播** | `include/llts/persistence/event_journal.hpp` | 64B 檔頭（含 `kSchemaHash` 與 Header CRC32）+ 逐筆 CRC32 校驗之 Append-only Binary Event Journal，以及 `DeterministicReplayRunner`（SHA-256 Bit-identical 驗證）。 |

---

## 二、外部二進位協定規格與零拷貝 / 預組樣板技巧

### 2.1 MoldUDP64 + ITCH 5.0 風格行情解碼（防 Torn Book）

```text
MoldUDP64 Datagram (Big-Endian on Wire):
┌──────────────────┬────────────────────┬──────────────────┬─────────────────────────────┐
│ Session (10B)    │ SequenceNum (8B)   │ MsgCount = K (2B)│ K × [2B Len | ITCH Payload] │
└──────────────────┴────────────────────┴──────────────────┴─────────────────────────────┘
   K == 0x0000: Heartbeat   |   K == 0xFFFF: End of Session
   Messages 0 .. K-2  ──► 自動標記 FLAG_BATCH_CONT (0x0002)
   Message  K-1       ──► 自動標記 FLAG_END_OF_PACKET (0x0001) ──► 唯一觸發策略回呼邊界
```

- **雙階段原子驗證**：`MoldUdp64Decoder::decode_packet()` 在呼叫任何 callback 之前先驗證全封包內所有 `[2B Length]` 均合法且不越界；若封包尾部截斷則整包拒絕，徹底防止半張封包污染委託簿。
- **非簿成交隔離**：ITCH `'P'`（`NonBookTrade`）解碼至 `L3OrderBook::record_non_book_trade()`（或 Canonical `MarketDeltaEvent` 中 `order_ref == 0`），只更新 `last_trade` 與 `total_volume`，絕不重複扣減簿上掛單量。

### 2.2 SoupBinTCP 拆黏包與 OUCH 預組裝訊息樣板（Pre-built Template）

一般下單序列化每次都要重寫封包長度、協定類型、交易所帳號、標的代碼與保留欄。LLTS 在 `OuchEnterOrderTemplate` 中將所有靜態欄位**於啟動期預先寫死在一條 `alignas(64)` Cache Line 緩衝區**中：

```text
Pre-built SoupBinTCP + OUCH EnterOrder Buffer (47 Bytes, alignas(64)):
[0..2]   SoupBinTCP Header: 0x00 0x2D 'U'                (靜態預填)
[3]      OUCH Type: 'O'                                  (靜態預填)
[4..11]  ClientOrderId (8B BE)                           ◄── 熱路徑覆寫 #1
[12]     Side ('B' / 'S')                                ◄── 熱路徑覆寫 #2
[13..16] Qty (4B BE)                                     ◄── 熱路徑覆寫 #3
[17..20] InstrumentId (4B BE)                            (靜態預填)
[21..28] PriceTicks (8B BE signed)                       ◄── 熱路徑覆寫 #4
[29..46] TIF / OrderType / STP / Strategy / Firm / Acct  (靜態預填)
```

在 Apple M3 上實測，熱路徑發單修補 `tmpl.patch(clord_id, side, qty, px)` 平均僅耗時 **`1.04 ns/order`（`959.18 M/s`）**；而 `SoupBinTcpStreamParser` 即使面對 **逐 1 Byte 切分（極端拆包）** 與多幀黏包也能以零動態配置 100% 精準重組。

---

## 三、`O(1)` L3 逐筆委託簿記憶體架構

`L3OrderBook` 徹底消滅 `std::map`（紅黑樹節點每次配置/指標跳躍引發大量 Cache Miss）與 `std::unordered_map` 的動態配置開銷：

```mermaid
flowchart LR
    OID["uint64_t order_id"] --> HASH["Open-Addressed Hash Table<br/>(Backward-Shift Deletion, 0 Tombstones)"]
    HASH -->|"SlabPool::Handle (gen+idx)"| SLAB["SlabObjectPool<br/>Intrusive Doubly-Linked OrderNodes"]
    SLAB <-->|"head / tail handles"| LVL["Contiguous Price Ladder<br/>4,096 Ticks around Anchor"]
    LVL -->|"set/clear bit"| L2["64 × uint64_t L2 Bitmaps"]
    L2 -->|"word non-zero"| L1["uint64_t L1 Root Mask"]
    L1 -->|"countl_zero / countr_zero (~4 insns)"| BBO["O(1) Best Bid / Best Ask & Top-5"]
```

- **為什麼用 Backward-Shift Deletion 而不用 Tombstone？** 高頻委託簿每秒執行數百萬次掛單與撤單；若使用 Tombstone 標記，數秒內整張雜湊表就會被 Tombstone 填滿導致查詢退化為 `O(N)`。Backward-Shift Deletion 在刪除槽位時將後續因碰撞偏移的元素往前補齊，讓整個交易日探測長度常駐 ~1.1。
- **兩層 64-bit 階層位元圖（4,096 Ticks）**：
  - 查 Best Bid：`w = 63 - std::countl_zero(l1_mask)` → `b = 63 - std::countl_zero(l2_masks[w])` → `idx = (w << 6) | b`；
  - 查 Best Ask：`w = std::countr_zero(l1_mask)` → `b = std::countr_zero(l2_masks[w])` → `idx = (w << 6) | b`；
  - 遇極端報價或行情大幅漂移超過 ±2,048 ticks 時，由預分配溢出陣列無縫承接並自動執行原地零配置 `reanchor()`（完整保留 FIFO 順位）。搬移前先確認兩側留在新視窗外的價位都放得進溢出陣列（每側 256 檔），放不下就不搬、簿子完全不變，不會遺失價位。
- **1,000 萬筆差分一致性驗證**：與 `std::map` 黃金參考簿 `ReferenceOrderBook` 跑滿 **10,000,000 筆**隨機混合流（含兩次整簿清空、大量穿價與非簿成交），累計完成 **1,000 萬次 BBO 逐筆核對 + 100,001 次前五檔雜湊核對，100% 完全一致**！

---

## 四、64-bit `ClientOrderId` 與表驅動亂序容錯 OMS

### 4.1 64-bit 位元封裝格式（`OrderIdCodec`）

| 位元區間 | 寬度 | 欄位 | 工程用途 |
| :--- | :---: | :--- | :--- |
| `[63:58]` | 6 bits | `SessionEpoch` | 區分當日重連/重啟紀元（0..63），防止跨重啟 ID 碰撞 |
| `[57:50]` | 8 bits | `StrategyId` | 1 ns 位元位移直接反解歸屬策略（0..255），免查全域對照表 |
| `[49:44]` | 6 bits | `GatewayId` | 1 ns 識別出站閘道（0..63），支援後續多閘道路由 |
| `[43:0]` | 44 bits | `MonotonicSeq` | 單調遞增序號（最高 17.59 兆筆），低位直接作為 OMS 陣列槽位索引 |

### 4.2 11 × 7 表驅動亂序容錯狀態轉移表（`OrderStateMachine`）

所有執行回報經由編譯期常數表 `kOmsTransitionTable[OrderState][OmsEventKind]` 派發，以下競態由自動化單元測試覆蓋。

| 真實競態場景 | 觸發順序 | OMS 處理與風控曝險不變量 |
| :--- | :--- | :--- |
| **Fill 早於 Accepted** | `PENDING_NEW` → `Executed(4)` → `Accepted` → `Executed(6)` | 在 `PENDING_NEW` 即扣減 `leaves_qty` 與 `pending_buy` 並加計 `net_position`；遲來 `Accepted` 安全標記 `ack_received` 不覆蓋狀態與餘量。 |
| **PendingCancel 在途全成交 + CancelReject** | `WORKING(10)` → `Cancel` → `Fill(4)` → `Dup Fill(4)` → `Fill(6)` → `CancelReject` | `PENDING_CANCEL` 期間**絕不提前釋放額度**；重複 `exec_id` 冪等攔截；全成交後遲來 `CancelReject` 靜默吸收不復活已終結委託。 |
| **PendingReplace 加量 + 在途成交 + Replaced** | `WORKING(10)` → `Replace(25)` → `Fill(4)` → `Replaced(25)` | 送出 `Replace(25)` 時即刻補扣最壞情境曝險至 `25`；在途成交 `4` 後保留曝險降為 `21`；`Replaced` 抵達精算 `new_leaves = 25 - 4 = 21` 並移交新 `ClOrdID`。 |
| **連續改單與撤單** | `Replace(A→B)` → `Replace(A→C)` 或 `Cancel(A)` | 第二次異動在本地回傳 `THROTTLED`，不覆蓋 B，也不重複預留。策略等回報後再依行情決定。 |
| **跨 ID 亂序成交** | `Fill(B)` 先於 `Replaced(A→B)`，或 `Fill(A)` 晚於 `Replaced(B→C)` | 前者依在途請求建立 B，後者沿替換鏈扣抵 C 的餘量。相同 `exec_id` 只入帳一次。 |
| **PendingReplace 加量遭拒（ReplaceReject）** | `WORKING(10)` → `Replace(30)` → `ReplaceReject` | 立即釋放多預扣的 `+20` 曝險並精準回退為 `WORKING(10)`，無任何額度洩漏。 |

---

## 五、Apple M3 實戰踩坑與三大工程發現

在真實 Apple M3 上執行基準測試與重播驗證時，量測尺規直接揪出三個教科書極少提及的真實底層陷阱：

::: warning 發現 1：OMS 開放定址表 Tombstone 累積導致 72× 延遲雪崩！
初版 `OrderStateMachine` 在委託進入終態後仍保留 `occupied = true`。壓測超過 4,096 筆委託後，整張表 100% 呈現 `occupied = true`，導致每次 `submit_new()` 呼叫 `find_order()` 都被迫線性掃描全部 4,096 槽，使內部 `Lapp` Tick-to-Trade 暴漲至 **`5,361.93 ns`**！

**根治解法**：拆分為 `active_orders_`（終態時立刻以 **Backward-Shift Deletion** 摘除，表負載常年 < 0.5%，探測深度 = 1）搭配直接映射的 `recent_terminal_[clord_id & mask]`（1 次陣列索引即可吸收遲來回報）。修復後 `Lapp` Tick-to-Trade 直接從 **`5,361.93 ns` 暴降至 `74.36 ns`（72.1× 加速！）**，`P50 = 83 ns`、`P99.9 = 125 ns`！
:::

::: tip 發現 2：Apple Silicon 16KB 分頁邊界 × 2 的冪次取樣共振
初版量測 1,000 萬筆 `L3OrderBook` 時，平均僅 `14.64 ns/op`，但直方圖 `P90` 卻離奇出現 `835 ns`！追查後發現：`sizeof(BookOp) == 32B`，Apple Silicon OS Page Size 為 `16,384 B = 512 × 32B`，而初版寫成 `const auto& op = ops[i]`（實際載入落於計時器內）並以 `(i & 63) == 0` 取樣。因 `512` 恰好是 `64` 的整數倍，導致 **12.5%（正好命中 P90！）** 的取樣點撞上 320 MB 測試陣列的 16KB 分頁 TLB/DRAM Miss！改為計時前傳值 `const BookOp op = ops[i]` 載入暫存器並採用互質取樣步距 `(i % 61) == 0` 後，真實 `L3OrderBook` 呈現 **`P50 = 41 ns`、`P99 = 42 ns`、`P99.9 = 84 ns`、`max = 500 ns`**（對比 `std::map` `max = 6,417 ns`，尾延遲緊緻 **12.8×**）！
:::

::: info 發現 3：多通道（UDP MD + TCP Exec）的事件溯源定序邊界
若在交易所模擬器產出端各自記錄行情與回報，離線重播會與實盤 SHA-256 產生差異——因為 `TradingPipeline::poll_once()` 優先輪詢 Exec 通道再輪詢 MD 通道，核心實際消費的定序順序與產出端兩條佇列的寫入順序不同。將 Event Journal 錄製點嚴格對齊至**交易核心單一入口（`poll_once(record_ingress)`）**後，Live 與 Offline Replay 達成 **100% Bit-identical SHA-256**！
:::

---

## 六、Apple M3 完整 Microbenchmark 實測數據（Release `-O3 -mcpu=native`）

### 6.1 `L3OrderBook` vs `std::map ReferenceOrderBook`（1,000 萬筆混合負載）

| 實作組別 | 吞吐量 | 平均耗時 | Min | P50 | P90 | P99 | P99.9 | Max | 熱路徑配置 |
| :--- | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: |
| **`L3OrderBook`（O(1) Bitmap + Slab）** | **`69.61 M/s`** | **`14.37 ns`** | `0 ns` | **`41 ns`** | `42 ns` | **`42 ns`** | **`84 ns`** | **`500 ns`** | **`0`** |
| `ReferenceOrderBook`（`std::map`） | `27.99 M/s` | `35.72 ns` | `0 ns` | `42 ns` | `83 ns` | `84 ns` | `125 ns` | `6,417 ns` | >10,000,000 |
| **機械同情改善幅度** | **`2.49×`** | **`2.49×`** | — | — | `1.98×` | `2.00×` | `1.49×` | **`12.83×`** | 100% 零配置 |

### 6.2 Wire Codec、端到端 `Lapp` Tick-to-Trade 與真實 POSIX Socket 閉環

| 基準測試項目 | 吞吐量 | 平均耗時 | Min | P50 | P90 | P99 | P99.9 | Max | `operator new` |
| :--- | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: |
| **MoldUDP64 + ITCH `AddOrder` 零拷貝解碼** | **`213.96 M/s`** | **`4.67 ns`** | `0 ns` | `0 ns` | `42 ns` | `42 ns` | `42 ns` | `333 ns` | **`0`** |
| **SoupBinTCP + OUCH 預組樣板 `patch()`** | **`959.18 M/s`** | **`1.04 ns`** | `0 ns` | `0 ns` | `42 ns` | `42 ns` | `42 ns` | `59 ns` | **`0`** |
| **端到端內部 `Lapp` Tick-to-Trade**<br>*(MoldUDP64 2-msg → L3Book → MM → Risk → OMS → 2×OUCH TX)* | **`13.45 M/s`** | **`74.36 ns`** | `17 ns` | **`83 ns`** | `84 ns` | **`84 ns`** | **`125 ns`** | `10,958 ns` | **`0`** |
| **POSIX Loopback UDP + TCP 真實 Socket RTT**<br>*(非阻塞 UDP 行情 → 解碼 → `TCP_NODELAY` 下單 → 回報接收)* | — | `22.46 µs` | `14.13 µs` | **`22.53 µs`** | `23.42 µs` | `35.84 µs` | `64.00 µs` | `98.26 µs` | — |

> **量測解析度說明**：Apple M3 `cntvct_el0` 底層硬體步進刻度為 `41.67 ns`，因此次 40 ns 的單筆操作在 HDR 直方圖上呈現 `0 / 41 / 42 / 83 / 84 ns` 的離散階梯，平均耗時則以 500 萬～1,000 萬筆連續壓測之總壁鐘時間計算。

---

## 七、確定性重播證據與全組態驗證矩陣

### 7.1 確定性重播 SHA-256 證據
- **Live 與 Replay 閉環**（`exchange_sim_demo`）處理 6,403 個 MoldUDP64 封包、7,164 筆 ITCH、1,241 筆下單、1,348 筆回報及 2,088 筆撮合成交。最終持倉 −30，MTM −3,439 ticks。兩者 SHA-256 均為 `9d4ded7dce2dc0218f94da0d0ae8b22052320dc76d577dd07384a61db499da97`。示範程式每步先排空輸入再送單，避免改價引發的 ITCH 回音讓虛擬時間停住。
- **1,000 萬筆 ITCH × 10 輪**（`test_pipeline_replay_and_sockets`）只重播行情，完全沒有委託回報。買賣各一次新單與一次改單後，OMS 仍在等回報，後續異動不會上線。這份合成行情新增的委託多於移除，約 1 萬個封包後就用完委託簿的 65,536 筆容量；簿從此[不完整](/specs/core-modules#incomplete-book)，策略不再被呼叫，所以留在本地的異動是 14,972 次（之前在錯誤的簿上持續決策，為 993,246 次）。每輪均送 4 筆，SHA-256 均為 `2d5c6180b966b8401eb608908e9fc7ca6a2eee111735149542a52db743b620da`。有回報的高流量驗證見 [Phase 4](/roadmap/phase-4)，前後差異見 [Phase 6](/roadmap/phase-6)。

### 7.2 多組態編譯與 Sanitizer 驗證矩陣

| 建置組態 | 啟用檢查器 / 旗標 | 覆蓋測試範圍 | 實測結果 |
| :--- | :--- | :--- | :---: |
| **`Debug`** | AddressSanitizer + UndefinedBehaviorSanitizer | 全部 **9/9** 測試（Phase 0 全部 5 組 + 120 萬組 Codec Fuzz + 1,000 萬筆 L3 差分 + 亂序 OMS/交易所 + 1,000 萬事件 × 10 次重播 + POSIX UDP/TCP 閉環） | **9/9 PASSED (0 warnings)** |
| **`TSan`** | ThreadSanitizer（ARM64 弱記憶體序驗證） | Phase 0 無鎖併發壓測 + Codec/OMS + 多執行緒 POSIX UDP/TCP Socket 拆黏包閉環 | **全數 PASSED (0 data races)** |
| **`Release`** | `-O3 -mcpu=native -fno-exceptions -fno-rtti` | 全部 **9/9** 測試 + `exchange_sim_demo` + `bench_phase0` & `bench_phase1` 嚴格 `ScopedNoAlloc = 0` | **9/9 PASSED + 全部達標** |

---

## 相關連結

- 返回 [各階段實測報告與學習紀錄索引](/roadmap/reports)
- 回顧 [Phase 0 實作與 Apple M3 實測報告](/roadmap/phase-0)
- 檢視 [Phase 0–6 學習路線、尺規與避坑指南](/roadmap/phases)
