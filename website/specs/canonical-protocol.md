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
| `0x0008` | **`FLAG_STALE`** | 標記行情來源心跳超時、A/B 雙線皆缺包或正處於補包重建中；`md-gw` 於無效簿期間主動發出，風控與策略收到即封鎖新開倉單（仍允許撤單）。 |
| `0x0010` | **`FLAG_PADDING`** | 標記 Padding 模式 SHM Ring 尾端折返時插入的對齊填充槽位（消費者直接跳過）。*(設計理由：以 `schema/canonical_events.yaml` 為唯一事實來源；硬體事件改以 `EventHeader.src_id = 0x4857` 識別，不再佔用旗標位元。)* |

::: danger 為何 `FLAG_END_OF_PACKET` / `FLAG_BATCH_CONT` 至關重要？（消滅 Torn Book 假套利）
想像一筆市價大單一次掃穿賣一與賣二兩檔，或交易所將一組跨檔更新打包於同一個 UDP 封包中送出。如果 `md-gw` 將其拆成數筆 `MarketDeltaEvent` 送入 Ring，而策略在**只讀到第 1 筆事件、還沒讀到第 2 筆事件時**就觸發訊號評估，策略會看到一個真實世界從未存在過的「**半更新委託簿（Torn Book / Crossed Book）**」，進而誤判出現瞬間價差並打出致命的虧損假套利單！

有了 `FLAG_BATCH_CONT`（批次未完）與 `FLAG_END_OF_PACKET`（批次結束）：
- OrderBook 逐筆更新內部結構，但**僅在 `FLAG_END_OF_PACKET` 置位時**才向策略派發 `on_book_update()` 回呼。
- 若為 256B `MarketBook5Snapshot`，因整包即為單一原子快照，預設自帶 `FLAG_END_OF_PACKET`。
:::

### 編譯期 `SCHEMA_HASH` 防錯配保護

YAML 產生器（`scripts/codegen/gen_schema.py`）對所有欄位名稱、型別、位移量、總長度與列舉值計算 **SHA-256 截斷的 64-bit 雜湊**，輸出 `constexpr uint64_t kSchemaHash`（目前為 `0x9EE341A8130E9FABULL`）。
- `llts-supervisor` 建立 SHM Ring 與 `NodeControl` 時將 `kSchemaHash` 寫入標頭；
- 任何子程序掛載 SHM 或開啟 Journal 檔時，若自身編譯的 `kSchemaHash` 與標頭不符，**啟動階段立即拒絕掛載並退出**，徹底杜絕跨程序版本錯位。

---

## 三、五大單槽核心訊息規格（64 Bytes, `slot_count = 1`）

以下結構與位移皆直接對應 **`schema/canonical_events.yaml`**（透過 `scripts/codegen/gen_schema.py` 產出 `include/llts/protocol/canonical_events.hpp`）。共通 `Side` 列舉為 **`NONE = 0`、`BUY = 1`、`SELL = 2`**（以 0 保留為無效預設值，避免未初始化結構被誤認為買單）。

### 1. `MarketDeltaEvent`（逐筆增量行情 / 委託簿異動，`EventType = 10`）

用於 L3 逐筆委託（ITCH Add/Modify/Delete/Execute）或 L2 增量更新。

```cpp
struct MarketDeltaEvent {
    EventHeader header;         // [0..23]   24B (slot_count = 1)
    uint64_t    order_ref;      // [24..31]   8B 交易所原始委託號 (L3 用; L2 填 0)
    int64_t     price_ticks;    // [32..39]   8B 定點價格
    int64_t     qty;            // [40..47]   8B 委託數量或成交數量
    uint64_t    exchange_ts_ns; // [48..55]   8B 交易所原始時戳 (ns)
    uint32_t    instrument_id;  // [56..59]   4B 內部統一商品 ID
    uint8_t     side;           // [60]       1B NONE(0) / BUY(1) / SELL(2)
    uint8_t     action;         // [61]       1B ADD/MODIFY/DELETE/TRADE/CLEAR/LEVEL_SET
    uint8_t     level_idx;      // [62]       1B 可選檔位索引
    uint8_t     reserved;       // [63]       1B 補齊零值
};
static_assert(sizeof(MarketDeltaEvent) == 64);
```

### 2. `OrderIntent`（策略下單 / 撤單 / 改單意圖，`EventType = 20`）

由 `llts-strategy` 寫入至 `llts-core` 的統一規格。因果追蹤鏈由 **`header.seq`** 承擔（策略將觸發快照的 `snap.header.seq` 寫入 `OrderIntent.header.seq`），省去重複欄位以容納 `orig_client_order_id`（支援撤單／改單關聯）與 64-bit `qty`。

```cpp
struct OrderIntent {
    EventHeader header;               // [0..23]   24B (header.seq 攜帶觸發行情序號)
    uint64_t    client_order_id;      // [24..31]   8B 64-bit 位元封裝唯一委託號
    uint64_t    orig_client_order_id; // [32..39]   8B 撤單 / 改單目標原始委託號
    int64_t     price_ticks;          // [40..47]   8B 委託限價
    int64_t     qty;                  // [48..55]   8B 委託數量 (正整數)
    uint32_t    instrument_id;        // [56..59]   4B 商品 ID
    uint8_t     side;                 // [60]       1B NONE(0) / BUY(1) / SELL(2)
    uint8_t     action;               // [61]       1B NEW(1) / CANCEL(2) / REPLACE(3)
    uint8_t     tif;                  // [62]       1B DAY(0) / IOC(1) / FOK(2) / GTC(3)
    uint8_t     strategy_id;          // [63]       1B 策略識別碼 (0..255)
};
static_assert(sizeof(OrderIntent) == 64);
```

### 3. `ExecutionReport`（交易所委託回報與成交確認，`EventType = 21`）

由 `llts-ord-gw` 轉換自 OUCH/FIX 回報後寫入 `llts-core`。具備 64-bit `client_order_id` 位元封裝與 **`exec_id` 冪等去重鍵**。

```cpp
struct ExecutionReport {
    EventHeader header;           // [0..23]   24B (slot_count = 1)
    uint64_t    client_order_id;  // [24..31]   8B 64-bit 位元封裝委託號
    uint64_t    exec_id;          // [32..39]   8B 交易所成交 / 回報唯一去重鍵
    int64_t     last_price_ticks; // [40..47]   8B 本次成交價格
    int32_t     last_qty;         // [48..51]   4B 本次成交量
    int32_t     leaves_qty;       // [52..55]   4B 交易所端剩餘未成交量
    uint32_t    instrument_id;    // [56..59]   4B 商品 ID
    uint8_t     exec_type;        // [60]       1B NEW_ACK/PARTIAL_FILL/FILL/CANCELED/REJECTED/CANCEL_REJECTED/EXPIRED
    uint8_t     order_status;     // [61]       1B PENDING_NEW/WORKING/PARTIALLY_FILLED/PENDING_CANCEL/FILLED/CANCELED/REJECTED/UNKNOWN
    uint8_t     side;             // [62]       1B NONE(0) / BUY(1) / SELL(2)
    uint8_t     reject_reason;    // [63]       1B 拒單原因碼 (RejectReason)
};
static_assert(sizeof(ExecutionReport) == 64);
```

#### 64-bit `ClientOrderId` 位元封裝設計（免查表路由與跨重啟防碰撞，IPC-04）

`OrderIdCodec`（`include/llts/exec/order_id_codec.hpp`）的通用欄位佈局為：

```text
Bit:  63    58 57        50 49    44 43                                        0
     ┌────────┬────────────┬────────┬──────────────────────────────────────────┐
     │ epoch  │ strategy   │gateway │            seq (44 bits)                 │
     │(6 bits)│  (8 bits)  │(6 bits)│                                          │
     └────────┴────────────┴────────┴──────────────────────────────────────────┘
```

在多程序節點（`sup::strategy_order_ids`，`include/llts/supervisor/node_order_ids.hpp`）中，因路由由 `core` 端 SOR 決定而非依 `gateway` 位元分派，故進一步將持久化 `boot_epoch`（12 bits）與策略重啟世代（12 bits）無衝突編入，徹底杜絕同 `--run-dir` 重開機或單策略重啟超過 64 次時的撞號風險：

```text
多程序節點配置（與 OrderIdCodec::strategy_id() 完全相容）：
Bit:  63    58 57        50 49    44 43          32 31                         0
     ┌────────┬────────────┬────────┬──────────────┬───────────────────────────┐
     │boot[5:0│ strategy   │boot    │ incarnation  │   per-incarnation seq     │
     │(6 bits)│  (8 bits)  │[11:6]  │  (12 bits)   │        (32 bits)          │
     └────────┴────────────┴────────┴──────────────┴───────────────────────────┘
```

- 僅憑一個 `uint64_t`，`llts-core` 與 `llts-ord-gw` 即可 `O(1)` 位元移位得知 `strategy_id`，且跨 **4,096 次開機 × 每開機 4,096 次策略重啟 × 每次 2³² 筆委託** 均保證不重複。

### 4. `ControlCommand`（控制面參數切換、啟停與急停指令，`EventType = 30`）

```cpp
struct ControlCommand {
    EventHeader header;      // [0..23]   24B (slot_count = 1)
    uint64_t    command_id;  // [24..31]   8B 單調遞增冪等指令鍵 (防重送重複生效)
    uint64_t    param0;      // [32..39]   8B 通用參數 0 (如 ARM 授權 token；落盤前清零)
    uint64_t    param1;      // [40..47]   8B 通用參數 1 (如 operator_id)
    int64_t     value_ticks; // [48..55]   8B 數值參數或開關值
    uint32_t    target_id;   // [56..59]   4B 目標策略 / 商品 / 閘道 ID
    uint16_t    cmd_type;    // [60..61]   2B ControlCmdType (ARM/DISARM/KILL/RECONCILE/...)
    uint8_t     scope;       // [62]       1B GLOBAL(0) / STRATEGY(1) / INSTRUMENT(2) / GATEWAY(3)
    uint8_t     reserved;    // [63]       1B 補齊零值
};
static_assert(sizeof(ControlCommand) == 64);
```

### 5. `HwAuditEvent`（硬體快路徑觸發與風控稽核回報，`EventType = 40`）

由 FPGA / Verilator RTL / `SwMockDevice` / `ShmDevice` 經由 Channel 4 DMA Audit Ring 主動推送；以 `header.src_id = 0x4857`（`"HW"`）區分硬體來源：

```cpp
struct HwAuditEvent {
    EventHeader header;          // [0..23]   24B (slot_count = 1, src_id = 0x4857)
    uint64_t    hw_ts_ns;        // [24..31]   8B 硬體單調時基時戳 (1 us/tick)
    uint64_t    trigger_rule_id; // [32..39]   8B [47:16]=bank_version | [15:0]=slot (0xFFFF=BANK_COMMIT)
    uint64_t    client_order_id; // [40..47]   8B 委託號；BANK_COMMIT 時為舊 bank 單調最高 Mold seq
    int64_t     price_ticks;     // [48..55]   8B 委託價；BANK_COMMIT 時為連續處理水位 contig_mold_seq
    int32_t     qty;             // [56..59]   4B 委託量
    uint16_t    instrument_id;   // [60..61]   2B 商品 ID
    uint8_t     audit_code;      // [62]       1B RULE_FIRED/RISK_BLOCKED/WATCHDOG_TRIP/BANK_COMMIT/KILL_ASSERTED
    uint8_t     hw_flags;        // [63]       1B 命中 bank 或 RISK_BLOCKED 攔截原因位元遮罩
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

### 256-byte（2 × 128B Cache Lines）精確記憶體佈局（`EventType = 11`）

```cpp
struct PriceQty {
    int64_t price_ticks; // [0..7]   8B 定點價格
    int64_t qty;         // [8..15]  8B 委託量
};
static_assert(sizeof(PriceQty) == 16);

struct MarketBook5Snapshot {
    EventHeader header;                 // [0..23]    24B (slot_count = 4, FLAG_END_OF_PACKET)
    uint32_t    instrument_id;          // [24..27]    4B 內部商品 ID
    uint8_t     bid_levels;             // [28]        1B 有效買盤檔數 (0..5)
    uint8_t     ask_levels;             // [29]        1B 有效賣盤檔數 (0..5)
    uint8_t     bid_valid_mask;         // [30]        1B bit0..4 標示買1..買5有效
    uint8_t     ask_valid_mask;         // [31]        1B bit0..4 標示賣1..賣5有效
    uint64_t    exchange_seq;           // [32..39]    8B 交易所行情序號
    uint64_t    exchange_ts_ns;         // [40..47]    8B 交易所撮合時戳
    int64_t     last_trade_price_ticks; // [48..55]    8B 最新成交價
    int64_t     last_trade_qty;         // [56..63]    8B 最新成交量
    int64_t     total_volume;           // [64..71]    8B 當日累計總成交量
    int64_t     turnover_ticks;         // [72..79]    8B 當日累計成交額 (ticks)
    int64_t     open_interest;          // [80..87]    8B 未平倉量 (期貨適用)
    uint64_t    reserved;               // [88..95]    8B 預留欄位
    PriceQty    bids[5];                // [96..175]  80B 買一至買五 (PriceQty x 5)
    PriceQty    asks[5];                // [176..255] 80B 賣一至賣五 (PriceQty x 5)
};
static_assert(sizeof(MarketBook5Snapshot) == 256);
```

::: tip `bid_valid_mask` / `ask_valid_mask` 與 `bid_levels` / `ask_levels`
當標的漲跌停鎖死或冷門商品不足五檔時，透過有效位元遮罩與檔位數即可判斷真實有效深度，避免將價格 0 誤讀為有效報價；漲跌停價由風控設定（`InstrumentRiskConfig`）維護而非每包重複攜帶。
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

- **進程內（In-Process）macOS 實作**（`include/llts/memory/mirrored_buffer.hpp`）：以 `mach_vm_allocate` 預留 `2 * N` 虛擬位址區間，再透過 `mach_vm_remap` 將前半段實體頁鏡像映射到 `base + N`（對齊 Apple Silicon 16 KiB 頁）。
- **跨程序（Cross-Process）SHM 實作**（`include/llts/ipc/shm_region.hpp`）：以 `shm_open` 建立具名共享記憶體物件，再透過兩次 `mmap(..., MAP_SHARED | MAP_FIXED, ...)` 映射到相鄰虛擬位址（macOS 與 Linux 皆適用）。HugePages（`MAP_HUGETLB`）尚未實作，列為 Linux 階段待辦（IPC-06）。
- **效果**：無論 256B `MarketBook5Snapshot` 落在 Ring 任何偏移位置，生產者與消費者都能直接取得單一連續指標，**完全零拷貝、零尾端折返分支**！

### `BookView` 與策略介面（IPC-07，組 C 決議 1 已統一）

- 策略只需實作一個 `StrategyConcept`（接收 `md::TopOfBook`、OUCH 解碼回報），由 `StrategyHost` / `GroupHost` 轉接：單程序管線餵入精確 L3 深度（`on_book(depth, …)`），多程序節點餵入 256B `MarketBook5Snapshot`（`on_snapshot`），回報則由 canonical `ExecutionReport` 轉為策略看得懂的事件。**同一份策略程式碼在兩種拓撲完全相同**，`node_vs_backtest` 驗證逐位元一致。
- 原生 REPLACE 的 canonical 語意：`ExecType::REPLACED` 以原始 `clord` 為鍵、`exec_id` 為後繼 `clord`、`qty` 為新總量；改單被拒以原始單的 `CANCEL_REJECTED` 回報，core 送給策略時以 `exec_id` 帶後繼 `clord`（`exec_id = 0` 是撤單被拒；交易所與閘道的回報分不出兩者，由 core 依在途的異動補上）；交易所直接拒絕後繼 `clord` 時，core 也轉成這一種回報；後繼單在 `REPLACED` 之前到達的回報由宿主先補成 `OuchReplaced`（`adopt_successor`）。
- `include/llts/core/book_view.hpp` 仍為 Phase 0 `DeterministicRuntime` 使用的具體類別；未另外定義 `BookViewConcept`，因為宿主轉接已讓策略介面一致。

---

## 五、單一事實來源（Single Source of Truth）：YAML 程式碼生成管線

為消除 C++ 核心、Python 分析工具、HAL 常數與 Phase 5 SystemVerilog RTL 之間手工同步 struct 位移量所引發的風險，所有內部二進位協定結構皆定義在 **`schema/canonical_events.yaml`**，由純標準函式庫 Python 產生器一次性輸出四份產物（IPC-05）：

```mermaid
flowchart LR
    YAML["schema/canonical_events.yaml<br/>(Single Source of Truth)"] --> GEN["scripts/codegen/gen_schema.py<br/>(驗證對齊 / 計算 SHA-256 SCHEMA_HASH)"]
    GEN --> CPP["include/llts/protocol/canonical_events.hpp<br/>(C++23 POD + offsetof static_assert)"]
    GEN --> PY["scripts/codegen/llts_events.py<br/>(Python struct 解碼器)"]
    GEN --> HAL["include/llts/hal/hal_constants.hpp<br/>(Phase 5 HAL 契約常數)"]
    GEN --> SV["rtl/llts_pkg.sv<br/>(SystemVerilog packed struct & localparam)"]
```

### YAML Schema 宣告範例與靜態驗證規則

```yaml
schema_version: 1
block_size: 64
max_span_slots: 4

events:
  - name: OrderIntent
    event_type: ORDER_INTENT
    slot_count: 1
    fields:
      - { name: header,               type: EventHeader }
      - { name: client_order_id,      type: uint64_t }
      - { name: orig_client_order_id, type: uint64_t }
      - { name: price_ticks,          type: int64_t }
      - { name: qty,                  type: int64_t }
      - { name: instrument_id,        type: uint32_t }
      - { name: side,                 type: uint8_t }
      - { name: action,               type: uint8_t }
      - { name: tif,                  type: uint8_t }
      - { name: strategy_id,          type: uint8_t }
```

`scripts/codegen/gen_schema.py --check` 已強制納入 CTest（`test_schema_codegen_check`）、`scripts/regression.sh` 與 GitHub Actions CI（`.github/workflows/ci.yml`），執行以下檢查，不通過即中斷建置／CI：
1. 每個欄位自然對齊（Natural Alignment），**零隱含編譯器 padding**；
2. 總位元組數嚴格等於 `block_size * slot_count`；
3. 所有 `event_type` 對應的數值唯一不重複；
4. 產生決定性 SHA-256 截斷 `kSchemaHash` 同步嵌入 C++、Python 與 SystemVerilog，且四份已提交產物與 YAML 100% 一致。

---

## 下一步閱讀

確立內部統一訊息契約後，下一章將深入 12 大核心引擎模組的內部資料結構與演算法設計：[核心子系統、風控、OMS 與對帳](/specs/core-modules)。
