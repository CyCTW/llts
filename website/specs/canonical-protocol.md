# 內部通用二進位訊息格式規格

在低延遲交易系統中，外部交易所協定五花八門（NASDAQ ITCH/OUCH、CME SBE、FIX 4.4、各期貨/現貨市場原生五檔快照封包），若讓策略、風控、OMS 或 Journal 直接耦合外部協定格式，會導致系統難以跨市場擴充且效能受限於重複解碼。

LLTS 採用 **「邊界轉換、核心統一（Translate at the Edge, Canonical in the Core）」** 原則：所有外部二進位或文字協定皆在 `llts-md-gw` 與 `llts-ord-gw` 邊界一次性解析完畢，系統內部所有 Ring、Journal、Strategy、Core、HAL 與 Replay 統一傳遞**固定 64-byte Block 對齊的不可變 POD 訊息**。

---

## 一、核心編碼公理

1. **固定 64-byte Block 倍數（64B / 256B）**：
   - 所有內部事件以 `64 bytes`（1 slot）為最小傳輸與落盤單位，多槽事件（如五檔 Snapshot）佔用連續 4 個槽位（`256 bytes`，恰為 2 條 Apple Silicon 128B cache lines 或 4 條 x86 64B cache lines）。
   - 每個結構皆強制通過編譯期斷言：`static_assert(std::is_trivially_copyable_v<T>)` 與 `static_assert(sizeof(T) == 64 * N)`。
2. **零指標、零變長陣列（Zero-Pointer Flat POD）**：
   - 嚴禁任何指標、`std::string`、`std::vector` 或 heap offset，確保資料跨 SHM 行程位址空間與 `mmap` Journal 落盤後皆可直接 `reinterpret_cast` 零拷貝讀取。
3. **本機位元組序（Native Little-Endian）**：
   - 外部網路大端序（Big-Endian）在閘道入口即完成 `bswap`；核心內部一律以本機 Little-Endian 運作，免除重複位元組翻轉。
4. **定點整數價格與防溢位名目金額**：
   - 所有價格欄位一律使用 `int64_t price_ticks`（依商品主檔定義 tick scale，例如 10⁻⁴），全面禁用 `float` / `double`。
   - 任何涉及 `price_ticks * qty` 的名目金額（Notional）或保證金計算，在風控核心內一律強制提升為 `__int128` 進行乘法與上下限比對，徹底杜絕 64-bit 有號整數溢位穿透風控。

---

## 二、統一 `EventHeader`（24 Bytes）與 `flags` 批次語意

所有內部訊息的前 24 bytes 皆為完全一致的 `EventHeader`，確保任何消費者、Journal 落盤器或除錯解碼器在未解析 Payload 前即可完成定序、型別分派、批次邊界判斷與版本校驗。

```cpp
struct alignas(8) EventHeader {
    uint64_t seq;        // [0..7]   全域或頻道單調遞增定序號
    uint64_t ts_ns;      // [8..15]  單調時鐘奈秒時戳 (TscClock / HW PTP)
    uint16_t type;       // [16..17] 訊息型別列舉 (EventType)
    uint16_t flags;      // [18..19] 批次邊界與狀態旗標位元遮罩
    uint16_t src_id;     // [20..21] 來源模組 / 閘道 / 交易所頻道 ID
    uint8_t  schema_ver; // [22]     協定主版本號
    uint8_t  slot_count; // [23]     佔用 64B 槽位數 (單槽=1, 五檔快照=4)
};
static_assert(sizeof(EventHeader) == 24);
```

### `flags` 關鍵位元定義與防 Torn Book 機制

| 位元遮罩 | 名稱 | 語意與核心防護作用 |
| :--- | :--- | :--- |
| `0x0001` | **`FLAG_END_OF_PACKET`** | 標記此事件為**交易所同一筆撮合事件或網路封包的最後一筆更新**。策略僅在觀察到此旗標後才觸發報價/套利決策。 |
| `0x0002` | **`FLAG_BATCH_CONT`** | 標記此事件屬於**原子交易批次的中間片段**（後面仍有同批次事件待套用）。OrderBook 套用變更，但策略抑制立即觸發。 |
| `0x0004` | **`FLAG_REPLAY`** | 標記事件來自歷史 Journal 重播或啟動恢復階段；策略與風控據此禁止對外真實送單或區分歷史狀態重建。 |
| `0x0008` | **`FLAG_STALE`** | 標記行情來源心跳超時、A/B 雙線皆缺包或正處於補包重建中；風控收到此旗標立即封鎖依賴該標的之新開倉單。 |
| `0x0010` | **`FLAG_SNAPSHOT_BOUNDARY`** | 標記增量與 Snapshot 接合點或盤前重置點，供委託簿進行清空或基準對齊。 |
| `0x0020` | **`FLAG_HW_ORIGINATED`** | 標記該事件由硬體快路徑（HAL / FPGA）觸發或回報，供 OMS 區分軟硬體額度帳本。 |

::: danger 為何 `FLAG_END_OF_PACKET` / `FLAG_BATCH_CONT` 至關重要？（消滅 Torn Book 假套利）
想像一筆市價大單一次掃穿賣一與賣二兩檔，或交易所將一組跨檔更新打包於同一個 UDP 封包中送出。如果 `md-gw` 將其拆成數筆 `MarketDeltaEvent` 送入 Ring，而策略在**只讀到第 1 筆事件、還沒讀到第 2 筆事件時**就觸發訊號評估，策略會看到一個真實世界從未存在過的「**半更新委託簿（Torn Book / Crossed Book）**」，進而誤判出現瞬間價差並打出致命的虧損假套利單！

有了 `FLAG_BATCH_CONT`（批次未完）與 `FLAG_END_OF_PACKET`（批次結束）：
- OrderBook 逐筆更新內部結構，但**僅在 `FLAG_END_OF_PACKET` 置位時**才向策略派發 `on_book_update()` 回呼。
- 若為 256B `MarketBook5Snapshot`，因整包即為單一原子快照，預設自帶 `FLAG_END_OF_PACKET`。
:::

### 編譯期 `SCHEMA_HASH` 防錯配保護

YAML 產生器在編譯期對所有欄位名稱、型別、位移量與列舉值計算 64-bit FNV-1a / SHA-256 截斷雜湊，輸出 `constexpr uint64_t SCHEMA_HASH`。
- `llts-supervisor` 建立 SHM Ring 時將 `SCHEMA_HASH` 寫入共享記憶體控制標頭；
- 任何子程序掛載 SHM 或開啟 Journal 檔時，若自身編譯的 `SCHEMA_HASH` 與標頭不符，**啟動階段立即拒絕掛載並退出**，徹底杜絕「升級了 `md-gw` 卻忘了重編 `strategy`」造成的靜默記憶體錯位。

---

## 三、五大單槽核心訊息規格（64 Bytes, `slot_count = 1`）

### 1. `MarketDeltaEvent`（逐筆增量行情 / 委託簿異動）

用於 L3 逐筆委託（ITCH Add/Modify/Delete/Execute）或 L2 增量更新。

```cpp
struct alignas(64) MarketDeltaEvent {
    EventHeader hdr;            // [0..23]   24B (slot_count = 1)
    int64_t     price_ticks;    // [24..31]   8B 定點價格
    uint64_t    venue_order_id; // [32..39]   8B 交易所原始委託號 (L3 用; L2 填 0)
    int64_t     qty;            // [40..47]   8B 委託數量或成交數量
    uint32_t    instrument_id;  // [48..51]   4B 內部統一商品 ID
    uint32_t    venue_seq;      // [52..55]   4B 交易所原始頻道序號
    uint8_t     action;         // [56]       1B Add/Modify/Delete/Trade/Clear
    uint8_t     side;           // [57]       1B Bid(0) / Ask(1)
    uint8_t     level_hint;     // [58]       1B 可選檔位提示 (0=未指定)
    uint8_t     reserved[5];    // [59..63]   5B 補齊零值
};
static_assert(sizeof(MarketDeltaEvent) == 64);
```

### 2. `OrderIntent`（策略下單 / 撤單 / 改單意圖）

由 `llts-strategy` 寫入至 `llts-core` 的單一規格。關鍵欄位 **`trigger_seq`** 構成完整因果追蹤鏈（Causal Chain），能精準追溯每一筆委託是由哪一筆行情事件或控制事件觸發。

```cpp
struct alignas(64) OrderIntent {
    EventHeader hdr;             // [0..23]   24B (slot_count = 1)
    uint64_t    client_order_id; // [24..31]   8B 64-bit 位元封裝唯一委託號
    uint64_t    trigger_seq;     // [32..39]   8B 因果鍵：觸發此意圖的行情/簿事件 seq
    int64_t     price_ticks;     // [40..47]   8B 委託限價 (市價單填保護價或 0)
    int32_t     qty;             // [48..51]   4B 委託數量 (正整數)
    uint32_t    instrument_id;   // [52..55]   4B 商品 ID
    uint16_t    strategy_id;     // [56..57]   2B 策略識別碼 (供風控與 STP 歸屬)
    uint16_t    account_id;      // [58..59]   2B 帳戶風控域 ID
    uint8_t     action;          // [60]       1B New(1) / Cancel(2) / Replace(3)
    uint8_t     side;            // [61]       1B Buy(0) / Sell(1)
    uint8_t     tif;             // [62]       1B DAY / IOC / FOK / POST_ONLY
    uint8_t     ord_type;        // [63]       1B Limit / Market
};
static_assert(sizeof(OrderIntent) == 64);
```

### 3. `ExecutionReport`（交易所委託回報與成交確認）

由 `llts-ord-gw` 轉換自 OUCH/FIX 回報後寫入 `llts-core`。具備 64-bit `client_order_id` 位元封裝與 **`exec_id` 冪等去重鍵**（防止網路重傳造成重複記帳）。

```cpp
struct alignas(64) ExecutionReport {
    EventHeader hdr;              // [0..23]   24B (slot_count = 1)
    uint64_t    client_order_id;  // [24..31]   8B 64-bit 位元封裝委託號
    uint64_t    exec_id;          // [32..39]   8B 交易所成交/回報唯一去重鍵
    int64_t     fill_price_ticks; // [40..47]   8B 本次成交價格
    int32_t     last_qty;         // [48..51]   4B 本次成交量
    int32_t     leaves_qty;       // [52..55]   4B 交易所端剩餘未成交量
    uint32_t    instrument_id;    // [56..59]   4B 商品 ID
    uint8_t     exec_type;        // [60]       1B Ack/Reject/PartialFill/Fill/Canceled/CancelReject
    uint8_t     ord_status;       // [61]       1B 交易所回報之當前狀態
    uint16_t    reject_code;      // [62..63]   2B 拒單 / 撤單失敗原因碼
};
static_assert(sizeof(ExecutionReport) == 64);
```

#### 64-bit `ClientOrderId` 位元封裝設計（免查表路由與跨重啟防碰撞）

```text
Bit:  63       56 55       44 43       32 31                         0
     ┌───────────┬───────────┬───────────┬────────────────────────────┐
     │ boot_epoch│ strategy  │ shard_id  │     monotonic_local_seq    │
     │  (8 bits) │ (12 bits) │ (12 bits) │         (32 bits)          │
     └───────────┴───────────┴───────────┴────────────────────────────┘
```

- 僅憑一個 `uint64_t`，`llts-core` 與 `llts-ord-gw` 在收到回報時**無需查詢雜湊表**即可 `O(1)` 位元移位得知該筆委託屬於哪次啟動代數（防跨重啟撞號）、哪個風控分片與哪個策略子帳本。
- 單策略單次啟動支援高達 `2³² ≈ 42.9 億` 筆委託不重複。

### 4. `ControlCommand`（控制面參數切換、啟停與急停指令）

```cpp
struct alignas(64) ControlCommand {
    EventHeader hdr;            // [0..23]   24B (slot_count = 1)
    uint64_t    cmd_id;         // [24..31]   8B 冪等指令唯一鍵 (防重送重複生效)
    uint64_t    target_version; // [32..39]   8B 預期設定版號 (樂觀鎖防覆寫)
    int64_t     param_value;    // [40..47]   8B 內聯數值或 RCU Double-Buffer 槽位索引
    uint32_t    operator_id;    // [48..51]   4B 操作員 / 自動控制服務稽核 ID
    uint32_t    target_id;      // [52..55]   4B 目標策略 / 帳戶 / 閘道 ID
    uint16_t    opcode;         // [56..57]   2B Arm/Disarm/Kill/RcuSwap/HwStage/HwCommit
    uint16_t    scope;          // [58..59]   2B Global / Account / Strategy / Venue
    uint32_t    checksum;       // [60..63]   4B 指令完整性校驗碼
};
static_assert(sizeof(ControlCommand) == 64);
```

### 5. `HwAuditEvent`（硬體快路徑觸發與風控稽核回報）

由 FPGA / Verilator RTL 經由 DMA Audit Ring 主動推送給 `llts-core`，讓軟體 OMS 與風控總帳能以微秒級精確入帳硬體自主觸發之委託。

```cpp
struct alignas(64) HwAuditEvent {
    EventHeader hdr;                 // [0..23]   24B (slot_count = 1, FLAG_HW_ORIGINATED)
    uint64_t    client_order_id;     // [24..31]   8B 硬體樣板填入之委託號
    uint64_t    hw_rx_ts_ns;         // [32..39]   8B RX MAC 收包硬體時戳
    uint64_t    hw_tx_ts_ns;         // [40..47]   8B TX MAC 送單硬體時戳
    int64_t     trigger_price_ticks; // [48..55]   8B 觸發當時觀測之市場價格
    uint16_t    rule_id;             // [56..57]   2B 命中之 CAM 規則編號
    uint16_t    bank_version;        // [58..59]   2B 當時生效之 Double-Bank 版號
    uint8_t     audit_code;          // [60]       1B Fired/BlockedQuota/BlockedKill/WatchdogTripped
    uint8_t     one_shot_disarmed;   // [61]       1B 1 = 該規則已自動撤防
    uint16_t    hw_latency_cycles;   // [62..63]   2B RX->TX 實測硬體時脈週期數
};
static_assert(sizeof(HwAuditEvent) == 64);
```

---

## 四、原生五檔 Snapshot 相容設計（`MarketBook5Snapshot`, 256B, `slot_count = 4`）

除了歐美主流的 L3 逐筆增量（ITCH）之外，包含台灣期交所（TAIFEX）、證交所（TWSE）與眾多亞洲衍生品市場，常提供**高頻原生五檔最佳買賣價量快照（Top-5 Level Snapshot）**。LLTS 在協定設計之初即原生納入 256-byte 多槽事件 `MarketBook5Snapshot`，而非事後打補丁。

### 為什麼不能用「拆成 10 筆增量」或「旁路 Seqlock」？

| 常見反模式 | 為何在 LLTS 中被否決 |
| :--- | :--- |
| **反模式 A：拆成 10 筆無批次 `MarketDeltaEvent`** | ① 放大 10 倍 Ring 寫入與 EventHeader 開銷；② 若漏標批次或中途遭遇快取抖動，策略極易讀到半套買賣盤的 **Torn Book**；③ 每檔都要做價位尋找，喪失快照「一次置換」的 `O(1)` 優勢。 |
| **反模式 B：放到旁路 Shared Memory Seqlock 覆寫** | ① 旁路覆寫會**直接破壞 Event Sourcing 與確定性重播**（Journal 裡無法精準重現策略在當時讀到的是第幾版 Seqlock 快照）；② 慢消費者在高速波動時容易長期重試（Livelock）。 |
| **LLTS 正解：Ring 內原生 256B 多槽事件（`slot_count = 4`）** | 單一原子事件直接進定序 Ring 與 Journal：兼顧**確定性重播**、**零 Torn Book**、**2 條 Apple Silicon 128B Cache Line 對齊**與**單次讀取即得全五檔**。 |

### 256-byte（2 × 128B Cache Lines）精確記憶體佈局

```cpp
struct alignas(128) MarketBook5Snapshot {
    // === Cache Line 0 (Offsets 0..127, 128 Bytes) ===
    EventHeader hdr;                    // [0..23]    24B (slot_count = 4, FLAG_END_OF_PACKET)
    uint32_t    instrument_id;          // [24..27]    4B 內部商品 ID
    uint32_t    venue_seq;              // [28..31]    4B 交易所行情序號
    uint64_t    exchange_ts_ns;         // [32..39]    8B 交易所撮合時戳
    int64_t     last_trade_price_ticks; // [40..47]    8B 當包最新成交價
    int64_t     total_volume;           // [48..55]    8B 當日累計總成交量
    int32_t     last_trade_qty;         // [56..59]    4B 當包最新成交量
    uint8_t     valid_bid_mask;         // [60]        1B bit0..4 標示買1..買5有效 (處理漲跌停空檔)
    uint8_t     valid_ask_mask;         // [61]        1B bit0..4 標示賣1..賣5有效 (處理漲跌停空檔)
    uint8_t     market_state;           // [62]        1B Open / Halted / LimitUp / LimitDown / Auction
    uint8_t     reserved0;              // [63]        1B 對齊填充
    int64_t     bid_price[5];           // [64..103]  40B 買一至買五定點價格
    int32_t     bid_qty[5];             // [104..123] 20B 買一至買五委託量
    uint32_t    reserved1;              // [124..127]  4B 補齊至 128B 邊界

    // === Cache Line 1 (Offsets 128..255, 128 Bytes) ===
    int64_t     ask_price[5];           // [128..167] 40B 賣一至賣五定點價格
    int64_t     upper_limit_ticks;      // [168..175]  8B 漲停價 (供風控與空檔判斷)
    int64_t     lower_limit_ticks;      // [176..183]  8B 跌停價
    int32_t     ask_qty[5];             // [184..203] 20B 賣一至賣五委託量
    uint32_t    bid_order_count[5];     // [204..223] 20B 買一至買五委託筆數 (無則填 0)
    uint32_t    ask_order_count[5];     // [224..243] 20B 賣一至賣五委託筆數 (無則填 0)
    uint32_t    reserved2[3];           // [244..255] 12B 預留延伸欄位
};
static_assert(sizeof(MarketBook5Snapshot) == 256);
```

::: tip `valid_bid_mask` / `valid_ask_mask` 如何優雅處理漲跌停鎖死與空檔？
當標的漲停鎖死時，賣盤五檔全空（`valid_ask_mask == 0x00`），或盤中冷門商品僅有三檔報價（`valid_bid_mask == 0x07`）。透過 5-bit 有效遮罩搭配 `std::popcount(mask)`，策略與風控只需一個位元指令即可得知真實有效深度，絕不會把「價格為 0」誤當作「市價零元賣出」。
:::

### Magic Ring Buffer：雙倍虛擬位址鏡像映射（跨尾端零拷貝原理）

當一個 64B 槽位的 Ring Buffer 同時混載 `slot_count = 1`（64B）與 `slot_count = 4`（256B）事件時，如果 `write_idx` 落在 Ring 尾端最後 2 個槽位，256B 結構就會跨過陣列尾端折返到開頭！傳統作法必須拆成兩次 `memcpy` 或浪費尾端填充空洞（Padding Dummy Event）。

LLTS 採用 **Magic Ring Buffer（Virtual Memory Mirrored Ring）**：將同一塊大小為 `N`（頁大小整數倍）的實體記憶體連續映射到兩段相鄰的虛擬位址 `[base, base + N)` 與 `[base + N, base + 2N)`。

```text
實體記憶體頁框 (Physical RAM, 大小 = N, 必為 VM Page Size 倍數)
  ┌──────────────────────────────────────────────────────────┐
  │ Slot 0 │ Slot 1 │ ...                 │Slot K-2│Slot K-1│
  └──────────────────────────────────────────────────────────┘
       ▲                                       ▲
       │           連續雙倍虛擬位址映射          │
  ┌────┴──────────────────────────┬────────────┴─────────────────────────┐
  │ Virtual [base .. base+N)      │ Virtual [base+N .. base+2N)          │
  │ [0][1] ... [K-2][K-1]         │ [0][1] ... [K-2][K-1]                │
  └───────────────────────────────┴──────────────────────────────────────┘
                   └─────── 256B Snapshot 直接線性讀寫 ──────┘
                        (零分支、零折返判斷、零 memcpy！)
```

- **macOS (Apple Silicon) 實作**：以 `mach_vm_allocate` 預留 `2 * N` 虛擬位址區間，再透過 `mach_vm_remap` 將前半段實體頁鏡像映射到 `base + N`（頁大小對齊 16 KiB）。
- **Linux 實作**：透過 `memfd_create`（或 `shm_open`）建立實體後端，兩次 `mmap(..., MAP_SHARED | MAP_FIXED, ...)` 映射至相鄰虛擬位址。
- **效果**：無論 256B `MarketBook5Snapshot` 落在 Ring 任何偏移位置，生產者與消費者都能直接取得單一連續 `const MarketBook5Snapshot*` 指標，**完全零拷貝、零尾端折返分支**！

### 統一 `BookView` 唯讀介面（策略層與資料源完全解耦）

為讓策略無需在意底層市場送來的是 L3 逐筆增量還是原生五檔快照，LLTS 提供統一的編譯期零開銷介面 `BookView`：

```cpp
struct LevelQuote {
    int64_t  price_ticks;
    int32_t  qty;
    uint32_t order_count;
};

template <typename BookImpl>
concept BookViewConcept = requires(const BookImpl& b, std::size_t depth) {
    { b.instrument_id() } noexcept -> std::same_as<uint32_t>;
    { b.best_bid() } noexcept -> std::same_as<LevelQuote>;
    { b.best_ask() } noexcept -> std::same_as<LevelQuote>;
    { b.bid_level(depth) } noexcept -> std::same_as<LevelQuote>;
    { b.ask_level(depth) } noexcept -> std::same_as<LevelQuote>;
    { b.bid_depth() } noexcept -> std::same_as<uint8_t>;
    { b.ask_depth() } noexcept -> std::same_as<uint8_t>;
    { b.is_stale() } noexcept -> std::same_as<bool>;
};
```

- 面對 L3 市場，`L3OrderBook` 實作 `BookViewConcept`（內部維護全深度價梯與訂單雜湊表）；
- 面對五檔快照市場，`Book5SnapshotView` 直接包裝 256B `MarketBook5Snapshot`，實作完全相同的 `BookViewConcept`，讓同一個做市或動能策略可無縫跨市場複用。

---

## 五、單一事實來源（Single Source of Truth）：YAML 程式碼生成管線

為徹底消除 C++ 核心、Python 分析工具與 Phase 5 SystemVerilog RTL 之間手工同步 struct 位移量所引發的災難，所有內部二進位協定結構一律定義在 **`schema/canonical_events.yaml`**，由 Python 產生器一次性生成三端契約：

```mermaid
flowchart LR
    YAML["schema/canonical_events.yaml<br/>(Single Source of Truth)"] --> GEN["tools/gen_schema.py<br/>(驗證對齊 / 計算 SCHEMA_HASH)"]
    GEN --> CPP["include/llts/protocol/events_gen.hpp<br/>(C++20 POD + static_assert)"]
    GEN --> PY["python/llts_tools/events_gen.py<br/>(Python struct / numpy dtype 解碼器)"]
    GEN --> SV["rtl/pkg/llts_pkg.sv<br/>(SystemVerilog packed struct & enum)"]
```

### YAML Schema 宣告範例與靜態驗證規則

```yaml
schema_version: 1
block_size_bytes: 64
endian: little

messages:
  - name: OrderIntent
    type_id: 2
    slots: 1
    align: 64
    fields:
      - { name: hdr,             type: EventHeader }
      - { name: client_order_id, type: u64 }
      - { name: trigger_seq,     type: u64 }
      - { name: price_ticks,     type: i64 }
      - { name: qty,             type: i32 }
      - { name: instrument_id,   type: u32 }
      - { name: strategy_id,     type: u16 }
      - { name: account_id,      type: u16 }
      - { name: action,          type: u8 }
      - { name: side,            type: u8 }
      - { name: tif,             type: u8 }
      - { name: ord_type,        type: u8 }
```

`tools/gen_schema.py` 在產生程式碼前強制執行四項靜態檢查，不通過即中斷建置：
1. 每個欄位自然對齊（Natural Alignment），**零隱含編譯器 padding**；
2. 總位元組數嚴格等於 `64 * slots`；
3. 所有 `type_id` 唯一不重複；
4. 產生決定性 `SCHEMA_HASH` 同步嵌入 C++ `constexpr`、Python 常數與 SystemVerilog `localparam`，確保軟硬體與離線工具鏈永遠使用完全一致的二進位記憶體視圖。

---

## 下一步閱讀

確立內部統一訊息契約後，下一章將深入 12 大核心引擎模組的內部資料結構與演算法設計：[核心子系統、風控、OMS 與對帳](/specs/core-modules)。
