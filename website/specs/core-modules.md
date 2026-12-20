# 核心子系統與風控／OMS／對帳規格

本章詳述 LLTS 內部 **12 大核心工程模組** 的演算法、記憶體佈局、並發控制與故障語意。所有模組皆遵循「快路徑零配置、零鎖、單一寫入者」與「確定性可重播」原則，並針對 Apple Silicon（ARM64 弱記憶體序、128B cache line）與 x86-64（TSO、64B cache line）進行雙平台機械同情設計。

---

## 模組 1：時鐘子系統（`TscClock` 與無除法線性校準）

低延遲系統在快路徑絕不能呼叫 `clock_gettime(CLOCK_MONOTONIC)`（尤其在未走 vDSO 或虛擬化環境下可能落入 syscall）。LLTS 定義 `ClockConcept`（Live / Replay 透過依賴注入切換），Live 模式使用硬體週期計數器搭配 **`__uint128_t` 定點無除法線性轉換**：

| 平台 | 底層硬體計數器指令 | 特性與注意事項 |
| :--- | :--- | :--- |
| **Apple Silicon (ARM64)** | `mrs %0, cntvct_el0`（輔以 `isb` 序列化邊界） | 固定頻率系統計數器（`cntfrq_el0`，Apple M 系列通常為 24 MHz，約 41.67 ns 解析度）；嚴格單調且跨核同步，不會受 CPU 動態降頻影響。 |
| **Linux x86-64** | `rdtsc` / `rdtscp`（量測起點配 `lfence`，終點配 `rdtscp` + `lfence`） | 須於啟動時檢核 `invariant_tsc` 與 `nonstop_tsc` 旗標；高解析度（~0.3 ns/cycle）。 |
| **網卡硬體時戳** | Linux `SO_TIMESTAMPING` + PTP (`ptp4l`/`phc2sys`) | Phase 4 起用於量測真實網卡線速延遲 `Lwire`，避免將核心協定棧排隊混入 `Lapp`。 |

### 無除法奈秒轉換公式

背景校準執行緒定期取樣 `(tsc_base, ns_base)` 並計算定點乘數 `mult`（位移量 `shift = 32`），快路徑將硬體 ticks 轉為奈秒僅需一次 128-bit 乘法與右移（**零除法指令**）：

```cpp
inline uint64_t ticks_to_ns(uint64_t now_ticks, const ClockCalib& c) noexcept {
    const uint64_t delta = now_ticks - c.base_ticks;
    const uint64_t ns_delta = static_cast<uint64_t>(
        (static_cast<__uint128_t>(delta) * c.mult) >> 32
    );
    return c.base_ns + ns_delta;
}
```

---

## 模組 2：SPSC / SPMC 無鎖匯流排與 `SlabObjectPool`

### 無鎖環形佇列（SPSC / SPMC Sequenced Ring）
- **128-byte Cache Line 對齊**：`write_idx` 與 `read_idx` 皆以 `alignas(128)` 隔離（同時滿足 x86 64B 與 Apple Silicon 128B 避免 False Sharing）。
- **影子索引快取（Cached Peer Index）**：生產者本地保留 `cached_read_idx`，僅在本地快取顯示佇列滿時才執行一次 `read_idx.load(std::memory_order_acquire)`，大幅降低 MESI/MOESI 快取行跨核彈跳（Ping-Pong）。
- **ARM64 弱記憶體序嚴格驗證**：所有跨核同步皆精準配對 `memory_order_release`（提交）與 `memory_order_acquire`（讀取），杜絕依賴 x86 TSO 隱含順序的隱性競態，並在 CI 中以 Apple Silicon + ThreadSanitizer 連續壓力驗證。
- **SPMC 慢消費者保護**：行情廣播採 SPMC 序列 Ring，各策略維護各自 `read_idx`；快路徑生產者**絕不等待慢消費者**，若某策略落後超過 Ring 深度則於消費端偵測序列覆寫（Overrun）並主動觸發該策略之 `FLAG_STALE` 重建。

### `SlabObjectPool`（零配置侵入式物件池 + Generation Handle）
- 啟動時一次性向作業系統申請並預觸碰固定數量物件槽位（如 100 萬筆活躍委託節點）。
- 釋放鏈表採侵入式單向自由鏈表（Freelist），配置與釋放皆為 **`O(1)` 且 3–5 條機器指令**。
- **Generation Handle 防 ABA / Use-After-Free**：對外不直接暴露裸指標，而採用 64-bit Handle（`32-bit slot_index | 32-bit generation`）。每次槽位回收時 `generation++`，即便發生極端亂序延遲事件引用舊 Handle，也能在 `O(1)` 比對中立即攔截無效存取。

---

## 模組 3：多源 A/B 雙線無分支仲裁與 Snapshot + 增量無縫補包

### A/B 雙線無分支仲裁（Arbitration）
交易所 Multicast 行情通常提供實體獨立的 Feed A 與 Feed B 冗餘線路。`llts-md-gw` 同時輪詢雙線：
- **快路徑正常序號**：維護 `expected_seq`，任一線路先抵達且 `pkt.seq == expected_seq` 立即放行並遞增 `expected_seq`；另一線隨後到達的 `pkt.seq < expected_seq` 直接靜默丟棄。
- **亂序暫存緩衝（Reorder Window）**：若 `pkt.seq > expected_seq` 且落在小型定長環形重排窗（例如 64 格）內，暫存並啟動微秒級計時等待另一線補齊；逾時未補齊即標記缺口並由 Warm Path 發起 TCP Snapshot / Recovery 請求。
- **同序異文隔離（Same-Seq Payload Mismatch）**：在稽核／安全模式下比對相同序號雙線封包校驗和（或關鍵欄位）；一旦發現同序號卻內容不同，立即標記該頻道 `FLAG_STALE` 告警並鎖定開倉，防止網卡 DMA 靜默位元翻轉或上游資料汙染。

### Snapshot + Incremental 無縫補包狀態機

```mermaid
sequenceDiagram
    participant MC as "Multicast Incremental (Live)"
    participant GW as "llts-md-gw (Buffer & Book)"
    participant TCP as "TCP Snapshot Server"

    Note over GW: "狀態: RECOVERING (對下游標記 FLAG_STALE)"
    MC->>GW: "持續緩衝即時增量封包 [seq=101, 102, 103, 104...]"
    GW->>TCP: "請求當前標的完整 Snapshot"
    TCP-->>GW: "回傳 Snapshot (as_of_seq = 102)"
    Note over GW: "1. 清空舊委託簿並載入 Snapshot<br/>2. 丟棄緩衝中 seq <= 102 的增量<br/>3. 依序套用 seq = 103, 104...<br/>4. 驗證無缺口後切換至 BOOK_SYNCED"
```

::: warning 接合點錯誤 = 靜默錯簿（Silent Book Corruption）
實務上最危險的 Bug 不是程式崩潰，而是「漏套用一筆刪除單」或「重覆套用一筆新增單」，導致本地委託簿出現永遠不會消失的「幽靈掛單（Phantom Liquidity）」。因此接合點演算法必須嚴格保證：**在開始接收 Snapshot 之前就必須先開啟 Incremental 緩衝，且 Snapshot 的 `as_of_seq` 必須落於緩衝區涵蓋範圍之內**，否則必須丟棄並重新發起補包。
:::

---

## 模組 4：`O(1)` L2 / L3 OrderBook

LLTS 的委託簿核心同時支援全逐筆 L3（Order-by-Order）與聚合價位 L2，並設計為對 L1/L2 CPU 快取極度友善：

1. **訂單查詢（Order Lookup）**：開放定址平鋪雜湊表（Flat Open-Addressing Hash Map，2 的冪次容量 + Robin Hood 或線性探測），以 `venue_order_id` 映射到 `SlabObjectPool` 內的 `OrderNode`（零鏈結配置、單快取行命中）。
2. **同價位時間優先（Price-Time FIFO）**：`PriceLevel` 透過**侵入式雙向鏈表（Intrusive Doubly-Linked List）**串接同價位所有 `OrderNode`，任意委託取消或部分成交皆為 `O(1)` 指標摘除。
3. **最佳價位定位（Best Bid / Best Ask）**：採用 **定長陣列價梯 + 兩層 64-bit 階層式位元圖（Hierarchical 64-bit Bitmap）**。
   - 每個價位是否非空對應 1 個 bit；
   - 尋找最優買價（最高非零位元）或最優賣價（最低非零位元）直接對應單條硬體指令 `std::countl_zero`（`clz`）與 `std::countr_zero`（`ctz`），**嚴格 `O(1)`（~2–3 cycles）**。
4. **差分驗證器（Differential Oracle）**：測試套件內建一份極簡、易於人工審計但較慢的 `std::map` 參考委託簿，對同一批 1,000 萬筆市場事件逐筆比對最優五檔價量與訂單數，要求 **100% 逐筆零差異**。

---

## 模組 5：多策略靜態派發與執行預算 Watchdog

- **編譯期靜態派發（Zero Virtual Overhead）**：在單程序直通模式下，策略容器透過 C++20 `StrategyConcept` 與 `std::tuple<StratA, StratB, ...>` + fold expression 進行靜態展開派發，免除 `vtable` 間接跳轉與分支預測失誤。
- **獨立子帳本（Strategy Sub-Ledger）**：每個策略在 `llts-core` 內皆有獨立的部位、掛單上限、當日損益與錯誤計數。
- **執行時間 Watchdog**：多策略共跑時，每次策略回呼前後記錄 `TscClock` 差值；若某策略單次事件處理超時（或連續觸發異常拒單/熔斷），Watchdog 自動將其降級或隔離並撤銷其殘單，**保護同核心或同系統其他策略的尾延遲**。

---

## 模組 6：Tier 1 同步 Pre-trade 風控（7 項檢查 + 最壞曝險 + STP）

所有委託在離開 `llts-core` 之前**必須同步通過** `InlinePreTradeRisk`。整份帳戶風控狀態壓縮於熱快取行內，目標延遲 **P50 < 25–50 ns**。

### 同步 7 項強制風控檢查清單

| 序號 | 檢查項目 | 檢查公式與不變量 | 違規處置 |
| :--- | :--- | :--- | :--- |
| **1** | **系統與多級急停閘門** | `global_armed && !kill_flags && !instrument_stale && strategy_enabled` | 立即拒絕，寫入風控拒單碼 |
| **2** | **價格合理性（Fat-Finger Price Collar）** | 限價須落於參考價（最新價或 BBO 中價）之 `±collar_bps` 內，且不得超出交易所漲跌停價 `[lower_limit, upper_limit]` | 拒絕異常偏移報價 |
| **3** | **單筆數量與名目金額上限** | `0 < qty <= max_order_qty` 且 `__int128(price_ticks) * qty <= max_order_notional`（防 64-bit 溢位） | 拒絕胖手指巨量委託 |
| **4** | **最壞在途部位曝險（Worst-Case Position）** | 買單：`pos + pending_buy + hw_reserved_buy + qty <= max_long`<br>賣單：`pos - pending_sell - hw_reserved_sell - qty >= max_short` | 拒絕超限開倉（平倉縮減曝險可依規則放行） |
| **5** | **全局／帳戶未實現虧損與保證金上限** | `realized_pnl + mark_to_market_unrealized_pnl >= -max_daily_loss` | 觸發超虧拒絕並可自動聯動策略級 Kill Switch |
| **6** | **滑動視窗頻率限制（Token Bucket / Rate Limit）** | 每秒 / 每 10ms 委託筆數與撤單比（OTR）不得超過交易所限流與內部防失控上限 | 拒絕超頻發單，防策略迴圈打爆交易所連線 |
| **7** | **跨策略自成交防護（Self-Trade Prevention, STP）** | 檢查同帳戶風控域內相反方向之活躍掛單最優價：買單價 `>= best_own_ask` 或賣單價 `<= best_own_bid` | 依設定採 `CancelNewest`（直接攔截新單）或 `CancelOldest` |

::: danger 風控額度釋放的絕對禁令
- **預扣時機**：`OrderIntent(New)` 通過風控的瞬間即原子計入 `pending_buy` / `pending_sell`。
- **禁止提前釋放**：當策略送出 `Cancel` 使委託進入 `PendingCancel` 狀態時，**嚴禁扣減 `pending_qty`**！唯有收到交易所明確的 `Canceled`、`Rejected` 或 `Filled` 終態回報，才依實際未成交量精準釋放對應額度。
:::

---

## 模組 7：六層獨立 Kill Switch 與合規防線

任何依賴「只有策略自己檢查一個布林旗標」的急停機制在生產環境都是脆弱的（策略若陷入死迴圈或網路阻塞，根本讀不到旗標）。LLTS 參照 SEC Rule 15c3-5 與 MiFID II RTS 6 思維，構築 **6 層彼此獨立的急停防線**：

| 層級 | 名稱 | 觸發位置與作用範圍 | 獨立性保障 |
| :--- | :--- | :--- | :--- |
| **L1** | **策略內部熔斷** | `llts-strategy` 內部異常計數、單策略回撤超限 | 僅停止單策略，不影響他策略 |
| **L2** | **`llts-core` 策略／帳戶級急停** | 封鎖目標策略或帳戶所有新單並自動發起 Mass Cancel | 即使策略程序活死鎖或暴走，核心仍可於微秒內徹底截斷 |
| **L3** | **`llts-core` 全域急停** | 全帳戶切換為 `DISARMED` / `CANCEL_ONLY`，拒絕一切新單 | 由 `llts-ctrl`、風控虧損閾值或 `supervisor` 觸發 |
| **L4** | **`llts-ord-gw` 最後出口閘門（OOB Kill Gate）** | 位於 TCP `send()` 前最後一行檢查的獨立原子旗標（可由獨立 CLI/OOB 指令直接寫入 SHM 觸發） | **即使 `llts-core` 本身發生 Bug 狂送新單，出口閘門仍可在 100% 獨立路徑物理攔截** |
| **L5** | **硬體 BAR0 Kill Register** | 直接寫入 FPGA / Verilator HAL `HalControlRegisters.kill_switch` 暫存器 + 5ms 心跳看門狗 | 軟體全面凍結時，硬體 5ms 內自動拉閘斷絕所有硬體快路徑送單 |
| **L6** | **交易所端 Cancel-on-Disconnect（COD）** | 向交易所申請連線層級 COD 機制；極端災難時直接斷開 `ord-gw` TCP 連線 | 主機斷電、核心崩潰或網路黑洞時的終極外部安全網 |

---

## 模組 8：表驅動亂序容錯 OMS 與多閘道 SOR

### 為什麼必須是「表驅動亂序容錯狀態機」？
在真實高速交易所環境中，回報順序並不總是照教科書演進：
- 撤單請求送出後，可能先收到 `PartialFill`、接著再收到 `Fill`、最後才收到 `CancelReject`（即 **撤單競態**）；
- 甚至在某些多引擎或 Drop Copy 路徑中，極端情況下 `Fill` 可能比 `NewAck` 更早抵達本地。

LLTS OMS 採用 **顯式狀態轉移表 `TransitionTable[CurrentState][ExecEvent]`**，所有非法或亂序轉移都有明確語意而非未定義行為：

```mermaid
stateDiagram-v2
    [*] --> PendingNew: "Risk OK & Sent"
    PendingNew --> Open: "NewAck"
    PendingNew --> PartiallyFilled: "PartialFill (早到容錯)"
    PendingNew --> Filled: "FullFill (早到容錯)"
    PendingNew --> Rejected: "NewReject (釋放全額)"
    PendingNew --> Unknown: "LinkDown / Timeout (保留額度)"

    Open --> PartiallyFilled: "PartialFill"
    Open --> Filled: "FullFill (釋放殘額)"
    Open --> PendingCancel: "CancelSent (不釋放額度!)"
    Open --> Unknown: "LinkDown (保留額度)"

    PartiallyFilled --> PartiallyFilled: "PartialFill (去重 exec_id)"
    PartiallyFilled --> Filled: "FullFill"
    PartiallyFilled --> PendingCancel: "CancelSent (不釋放額度!)"

    PendingCancel --> PartiallyFilled: "PartialFill (競態成交: 維持 PendingCancel!)"
    PendingCancel --> Filled: "FullFill (競態全成: 終態)"
    PendingCancel --> Canceled: "CancelAck (釋放剩餘 leaves_qty)"
    PendingCancel --> Open: "CancelReject (仍掛單)"
    PendingCancel --> Unknown: "LinkDown (保留額度)"

    Unknown --> Open: "三方對帳確認仍掛單"
    Unknown --> Canceled: "三方對帳確認已撤"
    Unknown --> Filled: "三方對帳確認已成"
```

- **冪等去重**：每筆委託記錄已處理之 `exec_id` 集合／最新序號，重送回報絕不重複加計成交量。
- **SOR 與 Session Striping**：當同一個交易所提供多條獨立 TCP Order Entry Session（用以避開單條連線限流或降低排隊延遲）時，SOR 依據 `instrument_id` 或 `client_order_id` 一致性分流（同一筆委託的新單與後續撤單必走同一 Session），並在某 Session 斷線時自動將**後續新單**切流至健康 Session（但絕不自動重送 `Unknown` 舊單）。

---

## 模組 9：RCU 雙緩衝非阻塞控制面

盤中調參（修改風控上限、調整做市報價價差、開關標的）若使用讀寫鎖（`std::shared_mutex`），會立刻引入系統呼叫或快取行寫者餓死毛刺。LLTS 採用 **RCU 雙緩衝（Ping-Pong Double Buffering）**：

1. 記憶體預分配兩份完整設定表 `ConfigSlot[2]` 與一個原子索引 `std::atomic<uint32_t> active_slot`。
2. `llts-ctrl` 將新參數寫入非活躍槽位 `next = 1 - active_slot`，驗證校驗和無誤後，送出 `ControlCommand(opcode = RcuSwap, param_value = next, target_version = v+1)` 至 Command Ring。
3. `llts-core` 在**事件迴圈的安全點（Safepoint，即兩筆市場事件邊界之間）**消費該指令，驗證版本號連續性後執行單次切換，並立刻寫入一條 `ControlAppliedEvent` 至 Event Journal。
4. **確定性保證**：離線重播時，引擎讀到 `ControlAppliedEvent` 會在完全相同的事件序號處切換到相同設定版本，確保盤中人工調參也能 100% 重播復現！

---

## 模組 10：`mmap` Journal、三方對帳與 Hot Standby Fencing

### Event Journal 持久化策略對照

::: tip 多程序節點的現況
`llts_node` 的 WAL 由 core 單一寫入者經有界 ring 交給 journald，group commit 後才釋放 ring；行情由 md-gw 獨立記錄。反壓、GAP、崩潰恢復與離線重播的完整契約見[核心 WAL 反壓與混合 Journaling](/specs/journal-backpressure)。以下兩種模式描述的是 `MmapSegmentedJournal` 本身的能力與 Phase 2/4 的單程序實驗。
:::

- **預分配 `mmap` 滾動分段（預設模式）**：`llts-journald` 預先建立固定大小（如 256 MB）的零填充分段檔並 `mmap` 順序寫入，由背景執行緒定期呼叫 `msync` / `fdatasync`；Hot Path 零磁碟延遲。若機器瞬間斷電可能遺失最後數毫秒尚未落盤的尾端事件，啟動時交由三方對帳補齊。
- **嚴格 WAL 模式（對照實驗模式）**：Phase 2/4 同步提供可選嚴格模式——強制 `OrderIntent` 完成 `fdatasync` 後才放行上線送單，用於量化持久化保證與尾延遲之間的真實權衡。

### 三方對帳（Three-Way Reconciliation）與異常處置
重啟（Stage 4）或盤中定時比對三方狀態：**本地 OMS（Local）** vs **交易所查詢（Venue Open Orders）** vs **獨立回報通道（Drop Copy）**：

| 差異型態 | 定義 | 強制安全處置 |
| :--- | :--- | :--- |
| **漏收成交（Missing Fill）** | 交易所／Drop Copy 有成交，本地因崩潰未落盤 | 自動依 `exec_id` 冪等補帳，更新持倉與已實現 PnL |
| **孤兒單（Orphan Order）** | 交易所仍掛著活躍委託，但本地帳本查無紀錄（崩潰前剛送出未落盤） | 立即發起自動撤單（或將其納管入帳並計入最壞曝險），未處置前禁止解鎖 `ARM_TRADING` |
| **幽靈單（Ghost Order）** | 本地認為仍在掛單，但交易所回報不存在 | 向 Drop Copy 交叉核對是否已成交或已撤，確認終態後修正本地帳本並告警 |

### Hot Standby HA 與 Fencing（防腦裂）
- Primary 持續將定序事件流複寫至 Standby（Standby 即時執行相同的 OMS/風控狀態機，維持熱帳本但出口處於封鎖態）。
- **Fencing 鐵律**：Standby 偵測 Primary 心跳失聯後，**絕不可直接開始下單**！必須先透過外部仲裁（例如交易所 Session 強制搶佔登出舊主、電源/網路交換器埠隔離或分散式租約 Epoch 失效）**證明舊主已無法向交易所送出任何封包**，並完成一次三方對帳清零 `Unknown` 單後，才允許接管成為新 Primary。

---

## 模組 11：全路徑觀測與遙測（T0–T5 HDR Histogram）

每筆關鍵交易鏈路皆帶有輕量 6 點時間戳探針（`TraceSpan`），採背景聚合為 **HDR Histogram（高動態範圍直方圖）**，避免高估或低估長尾：

```text
  T0            T1             T2             T3             T4             T5
[網卡/Socket收包]──[Feed解碼完成]──[委託簿更新完]──[策略產生意圖]──[風控+OMS通過]──[送出網卡/Socket]
  └──── Feed ────┘  └──── Book ───┘  └─── Strat ──┘  └─── Risk ───┘  └─── Encode ───┘
  └────────────────────────── Internal Tick-to-Trade (Lapp) ──────────────────────────┘
```

- 除延遲分布外，`llts-telemetryd` 同步追蹤盤中即時 **PnL（已實現 + Mark-to-Market）**、**OTR（委託成交比）**、**Ring 水位** 與 **Drop Counter**。

---

## 模組 12：商品主檔（Instrument Master）與交易日曆

- 開盤前由不可變靜態檔載入所有交易標的之 `instrument_id`、`symbol`、`tick_size`、`lot_size`、`price_scale`、合約乘數、當日漲跌停價與盤別時段（集合競價 / 連續撮合 / 午休 / 收盤）。
- 交易日曆提供精準的盤別狀態切換事件，讓風控與策略在集合競價不可撤單期、熔斷暫停期或臨近收盤強平窗皆能以確定性事件驅動。

---

## 下一步閱讀

軟體核心的 12 大模組已具備完整工業級韌性；當我們希望將關鍵微結構反射延遲進一步從微秒壓縮至**百奈秒級**時，下一章將展開：[軟硬體整合 HAL 與 Verilator RTL 規格](/specs/hw-sw-codesign)。
