# Phase 1 學習筆記與實戰報告：最小交易閉環 MVP、二進位協定、O(1) L3 委託簿與確定性重播

> **環境快照**：Apple M3（8 Cores, ARM64 / ARMv8.6-A, macOS Darwin 27.0.0）｜OS Page Size = **16,384 B (16 KB)**｜L1/L2 Cache Line = **128 B**｜`cntfrq_el0` = **1,000,000,000 Hz (1 GHz)**｜編譯器：Apple Clang 21.0.0（C++23, `-fno-exceptions -fno-rtti`）｜建置：CMake 3.30.1 + Ninja
>
> **唯一事實來源（BLD-05）**：本檔為離線摘要，完整且持續維護之版本見 [`website/roadmap/phase-1.md`](../website/roadmap/phase-1.md)（線上版：<https://cyctw.github.io/llts/roadmap/phase-1>）。

本筆記紀錄 LLTS **Phase 1（最小交易閉環 MVP）** 的完整架構實作、實測過程中於 Apple M3 抓出的三大真實工程陷阱（OMS Tombstone 退化 72× 加速、16KB 分頁邊界取樣共振、事件溯源定序邊界），以及全部 1,000 萬筆差分/重播、120 萬組 Codec Fuzz 與 POSIX Socket 閉環實測數據。

---

## 一、外部二進位協定編解碼（邊界轉換、核心統一）

遵循 Phase 0 拍板的「邊界轉換、核心統一」原則，所有網路端 Big-Endian 封包皆在進出系統邊界透過 `std::memcpy` + C++23 `std::byteswap`（[`include/llts/common/endian.hpp`](../include/llts/common/endian.hpp)）零拷貝轉換為本機 Little-Endian，100% 符合 strict-aliasing 與未對齊安全（ASan/UBSan 零警告），於 ARM64 編譯為單指令 `LDR` + `REV` + `STR`。

### 1.1 行情端：MoldUDP64 + ITCH 5.0 風格編解碼
- **MoldUDP64 外框**（[`include/llts/md/moldudp64_codec.hpp`](../include/llts/md/moldudp64_codec.hpp)）：
  - 20B 固定標頭：`10B Session` + `8B BE SequenceNumber` + `2B BE MessageCount`（`0x0000` = Heartbeat、`0xFFFF` = End of Session），後接 $K$ 筆 `[2B BE Length + ITCH Payload]`。
  - **雙階段原子校驗防 Torn Book**：先走訪一次確認全部 $K$ 筆邊界合法（無截斷、無長度為 0、無整數溢位），再派發零拷貝視圖；自動對前 $K-1$ 筆掛上 `FLAG_BATCH_CONT`、最後第 $K$ 筆掛上 `FLAG_END_OF_PACKET`，確保策略永遠只在封包完整結算後才看到委託簿。
- **ITCH 5.0 風格訊息**（[`include/llts/md/itch_codec.hpp`](../include/llts/md/itch_codec.hpp)）：
  - 支援 `SystemEvent ('S', 12B)`、`AddOrder ('A', 36B)`、`OrderExecuted ('E', 31B)`、`OrderCancel ('X', 23B)`、`OrderDelete ('D', 19B)`、`OrderReplace ('U', 39B)`、`NonBookTrade ('P', 48B)`（6-byte 48-bit 奈秒時戳），以及 `Book5Snapshot ('B', 216B)`（直轉為 Phase 0 256B `MarketBook5Snapshot`）。
  - Apple M3 實測：`MoldUDP64 + ITCH AddOrder` 完整零拷貝解碼平均僅 **`4.67 ns/msg`（`213.96 M/s`）**。

### 1.2 下單與回報端：SoupBinTCP + OUCH 5.0 與預組裝樣板（Pre-built Template）
- **SoupBinTCP 串流拆黏包**（[`include/llts/exec/soupbintcp_codec.hpp`](../include/llts/exec/soupbintcp_codec.hpp)）：
  - `[2B BE PacketLength][1B PacketType][Payload]`，支援 `'U'` Unsequenced Data、`'S'` Sequenced Data、`'R'/'H'` Client/Server Heartbeat、`'L'/'A'/'J'` Login 交握。
  - `SoupBinTcpStreamParser` 預分配固定緩衝區，完全無動態配置；無殘留位元組時直接零拷貝解析輸入緩衝，遇拆包（如逐 byte 抵達）或黏包（單次 `recv` 夾帶多幀）皆安全組裝，並拒絕 `length == 0` 或超過上限之畸形幀。
- **OUCH 5.0 風格訊息與 Pre-built Template**（[`include/llts/exec/ouch_codec.hpp`](../include/llts/exec/ouch_codec.hpp)）：
  - 進站 `Enter ('O', 44B)`、`Replace ('U', 36B)`、`Cancel ('X', 17B)`；出站 `Accepted ('A', 44B)`、`Executed ('E', 45B)`、`Canceled ('C', 30B)`、`Replaced ('U', 49B)`、`Rejected ('J', 23B)`。
  - **`OuchEnterOrderTemplate` 預組樣板**：啟動期一次性填妥 SoupBinTCP 3B 檔頭、`'O'`、Instrument、TIF、OrderType、STP、Firm、Account 等靜態欄位並 `alignas(64)` 常駐 L1 快取；熱路徑 `patch(clord_id, side, qty, price)` 僅覆寫 **4 個編譯期固定偏移欄位**，Apple M3 實測僅 **`1.04 ns/order`（`959.18 M/s`）**！

### 1.3 120 萬組對抗與模糊測試（Fuzzing）
`tests/test_codecs_fuzz.cpp` 在 ASan + UBSan 啟用與嚴格 `ScopedNoAlloc(true)` 守衛下，對 MoldUDP64/ITCH（60 萬組）與 SoupBinTCP/OUCH（60 萬組）注入隨機截斷、bit-flip、長度溢位（`0xFFFF`）、零長度與全隨機雜訊共 **1,200,000 組畸形封包**：**0 崩潰、0 越界讀取、0 UB、0 動態配置**。

---

## 二、極速 O(1) L3 逐筆委託簿（L3OrderBook vs std::map）

[`include/llts/md/l3_order_book.hpp`](../include/llts/md/l3_order_book.hpp) 以 100% 預分配、執行期零 `malloc/new` 打造完整逐筆 L3 委託簿：

1. **無墓碑開放定址雜湊表（Backward-Shift Deletion）**：
   - 2 的冪次容量（預設 131,072 槽覆蓋 65,536 筆活躍單，load factor ≤ 50%），使用 Fibonacci 乘法雜湊映射 `order_id -> SlabObjectPool::Handle`。
   - 刪除時採用 **Knuth Backward-Shift Deletion**，徹底消滅 Tombstone 堆積，經過 1,000 萬次連續增刪後探測長度仍維持 O(1)（~1.1 次）。
2. **侵入式物件池 FIFO 佇列（Intrusive Doubly-Linked List）**：
   - 使用 Phase 0 的 `SlabObjectPool<OrderNode, MaxOrders>` 預分配節點，以 64-bit `Handle::raw()` 串接同價位時間優先雙向鏈表，兼具 O(1) 任意節點摘除與 Generation ABA 防護。
3. **兩層 64-bit 階層位元圖價梯（4,096 Ticks = 64 × 64）**：
   - `uint64_t l1_mask` + `std::array<uint64_t, 64> l2_masks` 搭配 C++23 `std::countl_zero` / `std::countr_zero`，於 ARM64 編譯為約 4 道指令（`CLZ`/`RBIT` + 位移）即完成 O(1) Best Bid / Best Ask 定位與 Top-5 走訪。
   - 超出錨點視窗（±2,048 ticks）時無縫切換至零配置排序溢出陣列，並在價格長距離漂移時觸發 **原地零配置 `reanchor()`**（完整保留同價位 FIFO 順位）。
4. **正確區分簿上成交與非簿上 Trade Print**：
   - `execute_order()` 扣減掛單量並於歸零時自動移除節點與清除位元圖；
   - `record_non_book_trade()`（ITCH `'P'`）僅更新最新成交價量與總成交量，**絕不重複扣減簿上掛單量**。
   - 以純定點 `__int128` 整數提供 `microprice_ticks()` 與 `imbalance_bps()`，並可一鍵匯出 Phase 0 `BookView` / 256B `MarketBook5Snapshot`。

**1,000 萬筆差分驗證結果（`tests/test_l3_order_book.cpp`）**：
對照 `std::map` + `std::list` + `std::unordered_map` 的黃金參考實作 [`ReferenceOrderBook`](../include/llts/md/reference_order_book.hpp)，餵入 **10,000,000 筆**混合隨機流（含穿價、部分執行、改價改量、減量、刪單、兩次整簿清空與非簿成交），執行 **10,000,000 次逐筆 BBO 比對 + 100,001 次前五檔 FNV-1a 雜湊比對**：**100% 完全一致（0 差異）**！

---

## 三、高擬真交易所模擬器、64-bit ClOrdID 與亂序容錯 OMS

### 3.1 高擬真 FIFO 撮合模擬器（`ExchangeSimulator`）
[`include/llts/sim/exchange_simulator.hpp`](../include/llts/sim/exchange_simulator.hpp) 完整支援：
- 委託類型：`LIMIT`、`MARKET`、`DAY`、`GTC`、`IOC`、`FOK`（撮合前預掃可成交量，不足即全撤不留殘單）、`POST_ONLY (GTX)`（若將穿價立即拒單不吃流動性）。
- `Replace` 時間優先權語意：同價位**減量保留原 FIFO 順位**；**改價或加量**則喪失原順位並排至新價位尾端。
- Self-Trade Prevention（STP）：支援依 `firm_id` 判定 `CANCEL_NEWEST` 與 `CANCEL_OLDEST`。
- 自動產出真實 MoldUDP64/ITCH 與 SoupBinTCP/OUCH 二進位封包，並內建確定性背景造市流產生器 `SyntheticFlowGenerator` 與可配置延遲/丟包管線 `NetworkPipe`。

### 3.2 64-bit 位元封裝 `OrderIdCodec`（1 ns 免查全域 Hash）
[`include/llts/exec/order_id_codec.hpp`](../include/llts/exec/order_id_codec.hpp) 將 `ClientOrderId` 精確封裝為：
```text
[63:58]  6b SessionEpoch (0..63)
[57:50]  8b StrategyId   (0..255)
[49:44]  6b GatewayId    (0..63)
[43:0]  44b MonotonicSeq (0..17.59 兆)
```
收到回報時僅需位元遮罩 `clord_id & (MaxOrders - 1)` 即可在 ~1 ns 內直達 OMS 槽位與所屬策略。

### 3.3 11 × 7 表驅動亂序容錯 `OrderStateMachine`
[`include/llts/exec/order_state_machine.hpp`](../include/llts/exec/order_state_machine.hpp) 以編譯期常數表 `kOmsTransitionTable[11][7]` 驅動，完整通過全部實盤競態測試：
- **`Fill` 早於 `Accepted` 抵達**：於 `PENDING_NEW` 即正確記帳並轉為 `PARTIALLY_FILLED`/`FILLED`，遲來的 `Accepted` 安全吸收而不回退狀態或重置 `leaves_qty`。
- **`PendingCancel` 期間成交 + 重複 `exec_id` + 遲來 `CancelReject`**：`PENDING_CANCEL` 嚴禁提前釋放曝險；重複 `exec_id` 由 O(1) `ExecIdDedupSet` 冪等過濾；全成交後的 `CancelReject` 安全忽略。
- **同一張單只容許一次在途異動。** 送出改單或撤單後，直到收到回報才可再次異動。若新 ID 的成交或撤單先抵達，OMS 依原請求建立後繼單。舊 ID 的遲到成交沿替換鏈扣抵現存餘量，成交價與 `exec_id` 維持原值。
- **`PendingReplace` 期間在途成交 + 最壞曝險預留**：送出加量 Replace 時立即補提最壞情境曝險 `max(current_reserved, new_qty - cum_qty)`；收到 `Replaced` 時以 `max(0, new_qty - cum_qty)` 精準計入在途成交並歸還溢扣；收到 `ReplaceRejected` 時立即釋放多預留額度並回退至真實活單狀態。

---

## 四、Apple M3 實戰踩坑與三大關鍵工程發現

在真實 Apple M3 上實跑基準與重播驗證時，我們當場抓出並解決了三個極具教材價值的真實問題：

### 發現 1：OMS 開放定址 Tombstone 累積導致 72× 延遲雪崩！
- **現象**：第一版 `OrderStateMachine` 讓終態委託（`CANCELED`/`FILLED`）保留 `occupied = true` 等後續覆寫。在 100 萬次 `Lapp` Tick-to-Trade 壓測中，送滿 4,096 筆後整張表 100% 呈現 `occupied = true`，導致每次 `submit_new` 呼叫 `find_order` 都被迫線性掃描全部 4,096 個槽，將單筆 Tick-to-Trade 拖慢至 **`5,361.93 ns`**（`0.19 M/s`）！
- **解法**：將活單表 `active_orders_`（終態時立即以 **Backward-Shift Deletion** 移出，負載率常年 < 0.5%，探測次數 = 1）與直接映射終態快取 `recent_terminal_[clord_id & mask]`（1 次陣列存取即可查詢近期終態並吸收遲來回報）分離。
- **成果**：完整端到端 `Lapp` Tick-to-Trade 瞬間由 **`5,361.93 ns` 驟降至 `74.36 ns`（72.1× 加速！）**，`P50 = 83 ns`、`P99.9 = 125 ns`！

### 發現 2：Apple Silicon 16KB 分頁邊界 × 2 的冪次取樣共振
- **現象**：初版 `bench_phase1` 量測 1,000 萬筆 `L3OrderBook` 時，平均耗時僅 `14.64 ns/op`，但 `P90` 卻離奇飆到 `835 ns`！
- **根因剖析**：測試向量 `ops` 每筆 `sizeof(BookOp) == 32B`，而 Apple Silicon 分頁大小為 `16,384 B = 512 × 32B`。初版以 `const auto& op = ops[i]` 取參考（實際記憶體載入落於計時器 `[s0, s1]` 內），且取樣條件為 `(i & 63) == 0`。由於 `512` 恰好是 `64` 的整數倍，導致每 8 次取樣就有 1 次（12.5%，正好撞在 P90！）命中 320 MB 測試向量的 16KB TLB/DRAM Miss！
- **解法**：計時前以傳值 `const BookOp op = ops[i]` 將輸入載入暫存器，並改用與 512 互質之取樣步距 `(i % 61) == 0`。
- **成果**：量測假象完全消除，呈現 `L3OrderBook` 真實分佈：**`P50 = 41 ns`、`P99 = 42 ns`、`P99.9 = 84 ns`、`max = 500 ns`**（對比 `std::map` 的 `max = 6,417 ns`，尾延遲緊緻 **12.8×**）！

### 發現 3：多輸入佇列（UDP MD + TCP Exec）的事件溯源定序邊界
- **現象**：初版在 `ExchangeSimulator` 產出端各自記錄 MD 與 Exec 至 Event Journal，結果離線重播的 SHA-256 與實盤不符。
- **根因**：實盤中行情（UDP）與執行回報（TCP）走兩條獨立通道，`TradingPipeline::poll_once()` 優先輪詢 Exec 再輪詢 MD；產出端的先後順序不等於核心實際消費的定序順序！
- **解法**：將 Journal 錄製點前移至核心入口 `poll_once(record_ingress)`，精準記錄每一筆真正進入交易核心的定序事件流。
- **重驗 Live 與 Replay。** 改單互斥後，示範程式改為每步先排空核心輸入，再送單，避免同一時刻的自我報價回音。Live 與 Replay 皆為 `9d4ded7dce2dc0218f94da0d0ae8b22052320dc76d577dd07384a61db499da97`。另一份僅有行情、沒有委託回報的 1,000 萬筆重播每輪只送出 2 筆新單與 2 筆改單，10 輪均為 `2d5c6180b966b8401eb608908e9fc7ca6a2eee111735149542a52db743b620da`。詳見 [Phase 6 事件與雜湊比對](phase6-learning-notes.md)。

---

## 五、Apple M3 完整 Microbenchmark 數據表（Release `-O3 -mcpu=native`）

| 基準測試項目 | 吞吐量 | 平均耗時 | Min | P50 | P90 | P99 | P99.9 | Max | 動態配置 |
| :--- | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: |
| **`L3OrderBook`（O(1) Bitmap + Slab，1,000 萬筆）** | **`69.61 M/s`** | **`14.37 ns`** | `0 ns` | **`41 ns`** | `42 ns` | **`42 ns`** | **`84 ns`** | **`500 ns`** | **`0`** |
| `ReferenceOrderBook`（`std::map`，1,000 萬筆） | `27.99 M/s` | `35.72 ns` | `0 ns` | `42 ns` | `83 ns` | `84 ns` | `125 ns` | `6,417 ns` | >10M |
| **相對加速比（`L3OrderBook` vs `std::map`）** | **`2.49×`** | **`2.49×`** | — | — | `1.98×` | `2.00×` | `1.49×` | **`12.8×`** | 零配置 |
| **MoldUDP64 + ITCH `AddOrder` 零拷貝解碼** | **`213.96 M/s`** | **`4.67 ns`** | `0 ns` | `0 ns` | `42 ns` | `42 ns` | `42 ns` | `333 ns` | **`0`** |
| **SoupBinTCP + OUCH 預組樣板修補（Patch）** | **`959.18 M/s`** | **`1.04 ns`** | `0 ns` | `0 ns` | `42 ns` | `42 ns` | `42 ns` | `59 ns` | **`0`** |
| **端到端內部 `Lapp` Tick-to-Trade（2-msg 封包 → 2 筆下單）** | **`13.45 M/s`** | **`74.36 ns`** | `17 ns` | **`83 ns`** | `84 ns` | **`84 ns`** | **`125 ns`** | `10,958 ns` | **`0`** |
| **POSIX Loopback UDP + TCP 真實 Socket 全閉環 RTT** | — | `22.46 µs` | `14.13 µs` | **`22.53 µs`** | `23.42 µs` | `35.84 µs` | `64.00 µs` | `98.26 µs` | — |

> *註：Apple M3 `cntvct_el0` 硬體底層步進刻度為 `41.67 ns`（24 MHz 放大至 1 GHz），故低於 41 ns 的單次操作在直方圖中離散落於 `0 / 41 / 42 / 83 / 84 ns` 階梯；平均耗時則由 500 萬～1,000 萬次總壁鐘時間精確算得。*

---

## 六、全組態測試驗證結果

- **Debug（ASan + UBSan）**：**9/9 PASSED（0 warnings）** — 含 Phase 0 全部 5 組 + 120 萬組 Codec Fuzz + 1,000 萬筆 L3 差分一致 + 亂序 OMS 競態 + 1,000 萬事件 × 10 次 SHA-256 確定性重播 + POSIX UDP/TCP 閉環。
- **TSan**：**6/6 + POSIX UDP/TCP 多執行緒閉環 PASSED（0 data races）**。
- **Release（`-O3 -mcpu=native`）**：**9/9 PASSED** + `exchange_sim_demo`（Live == Replay SHA-256 100% Bit-identical）+ `bench_phase0` & `bench_phase1` 全數達標。
