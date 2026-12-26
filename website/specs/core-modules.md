# 核心子系統與風控／OMS／對帳規格

本章詳述 LLTS 內部 **12 大核心工程模組** 的演算法、記憶體佈局、並發控制與故障語意。所有模組皆遵循「快路徑零配置、零鎖、單一寫入者」與「確定性可重播」原則，並針對 Apple Silicon（ARM64 弱記憶體序、128B cache line）與 x86-64（TSO、64B cache line）進行雙平台機械同情設計。

---

## 模組 1：時鐘子系統（`HardwareClock` 與無除法線性校準）

低延遲系統在快路徑絕不能呼叫 `clock_gettime(CLOCK_MONOTONIC)`（尤其在未走 vDSO 或虛擬化環境下可能落入 syscall）。LLTS 定義 `ClockConcept`（Live / Replay 透過依賴注入切換），Live 模式由 **`HardwareClock`**（`include/llts/common/clock.hpp`）使用硬體計數器搭配 **`__uint128_t` 定點無除法線性轉換**：

| 平台 | 底層硬體計數器指令 | 特性與現況說明（RSK-14） |
| :--- | :--- | :--- |
| **Apple Silicon (ARM64)** | `mrs %0, cntvct_el0`（輔以 `isb` 序列化邊界） | 實測 Apple M3 上 `cntfrq_el0` 回報 1 GHz，但硬體計數器實際每 **41.67 ns（相當於 24 MHz）** 步進一次；嚴格單調且跨核同步，不受動態降頻影響。 |
| **Linux x86-64** | `rdtsc` / `rdtscp` | 啟動期 `invariant_tsc` / `nonstop_tsc` 檢核列為 Linux 階段待辦（目前僅於建構時校準）。 |
| **網卡硬體時戳** | Linux `SO_TIMESTAMPING` + PTP | 列為 Linux 實機階段項目，單機 macOS 模擬不含網卡硬體時戳。 |

### 無除法奈秒轉換公式

`HardwareClock` 目前於建構時呼叫一次 `calibrate()` 取樣 `(base_ticks, base_ns)` 並計算定點乘數 `mult`（位移量 `shift = 32`），無背景校準執行緒（因 `cntvct_el0` 為固定頻率時基，單機測試期間無顯著漂移；長跑背景重校列為 Linux 生產強化項）：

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
- **ARM64 弱記憶體序嚴格驗證**：所有跨核同步皆精準配對 `memory_order_release`（提交）與 `memory_order_acquire`（讀取），杜絕依賴 x86 TSO 隱含順序的隱性競態，並在合併前的本機完整回歸中以 Apple Silicon + ThreadSanitizer 連續壓力驗證。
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
- **亂序暫存緩衝（Reorder Window，GW-04）**：`AbFeedArbiter` 預設暫存 **128 格**、單線逾時 **1 ms**、雙線缺口寬限 **50 µs**（因 macOS 排程與 SHM pipe 批次抖動需要較寬容限）；逾時未補齊即宣告缺口並由 `GapRecoveryManager` 發起快照補包，同時 `md-gw` 對下游持續發布 `FLAG_STALE` 快照。
- **同序異文處置（Same-Seq Payload Mismatch）**：實作比對雙線同序號封包內容，偵測到異文時遞增 `content_mismatches` 計數器告警並採先到者（不直接鎖倉，以先保留可用性並提供觀測指標為 MVP 取捨；是否改為自動鎖倉待組 C 評估）。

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

### 行情重新開始 {#feed-restart}

交易所重啟後，行情序號會從 1 重新開始。只比序號的話，新訊息全部會被當成重複而丟掉，直到新序號追過舊的，之後又套用在舊的簿上。`md-gw` 因此分辨「晚到或重複的封包」與「重新開始」：

| 現象 | 判定 |
| :--- | :--- |
| 同一條線連續 2 個封包帶著新的 MoldUDP64 session | 重新開始（`new session`）。離開的 session 會記住，晚到的舊封包不會讓它回來 |
| session 相同，某條線的序號比**它自己**送過的低，而且 2 個封包的內容與之前同序號的不同 | 重新開始（`sequence numbers started over`） |
| 同上，但舊序號已超出比對範圍（最近 8,192 則），或只有心跳 | 連續 3 個封包、持續 5 ms，期間兩條線都沒有舊序號的新訊息，才算重新開始 |
| 內容與之前同序號的相同 | 重複或晚到，不算 |
| 一條線落後另一條 | 不算：它的序號相對自己沒有倒退 |
| 被跟隨的線都不再送新訊息 | 停滯（見下），由新的快照決定跟哪一個行情（`found by a snapshot`） |

判定後立刻清空舊簿，`md_synced` 變成 0，並發布沒有任何檔位的 `FLAG_STALE` 快照，直到用新行情的快照重建完成。不同步期間 core 不接受新單與改單，撤單照常，[硬體規則](/specs/hw-sw-codesign#hw-stop)也會撤下。判定之前要求的快照一律不用，快照的 session 與序號也必須和跟隨的行情一致。

快照可能比線路更早反映重啟：`md-gw` 落後時，佇列裡還有舊行情。線路仍持續送來新訊息（20 ms 內有過）時，先不採用矛盾的快照，等線路自己走到新行情；最多比平常多等 2 秒，之後以快照為準。

**兩條線不同步切換。** 先切換的線決定新行情，另一條先不採用，等它也送出新行情的內容才恢復雙線仲裁。session 相同、而舊序號仍在另一條線上持續送出新訊息時，維持跟隨舊的，直到它停止。

**沒有新行情。** 簿有效但一直沒有新訊息時，也不再視為同步：

- `STALLED`：持續 250 ms 有封包（至少 8 個），但沒有一個是新的。快照比佇列中的行情新時，線路正在追上的封包不算停滯。
- `SILENT`：2 秒完全沒有封包，連心跳都沒有。這和 core 拒絕依舊價格下單的時限（`max_md_age_ns`）相同。

這兩種情況下，單靠快照不會恢復同步，線路必須先送來新訊息，或「沒有遺漏」的心跳。行情清淡但仍有心跳時不受影響。

**看狀態。** `llts_node ctl <tag> status` 有一行行情狀態；supervisor 會記錄每次重新開始，以及超過 1 秒的不同步。

```text
market data  UP for 12.4 s  synced=1  last new 0.0 s ago  line A 0.0 s ago  line B 0.0 s ago (other session or numbering, not used)  started over=1 (last 12.5 s ago: new session)  ok
market data  DOWN for 3.1 s  synced=0  last new 5.1 s ago  line A 5.1 s ago  line B 5.1 s ago  reason: no packets on either line
```

**限制。** session 相同、兩條線都中斷很久，新序號又已超過舊的時，看起來和漏封包一樣：同樣會以快照重建，但不會計為重新開始。快照服務必須回覆自己的 session。

### 自己被暫停之後，不用舊行情下單 {#pause}

程序被暫停（`SIGSTOP`、機器太忙排不到、機器休眠）後恢復時，ring 裡還留著暫停前的行情與委託。`md-gw` 讀到積壓的封包時蓋上的是恢復後的時間，所以看起來像新行情。`md-gw`、core 與策略因此各自檢查自己（`common::PauseWatch`，`include/llts/common/pause_watch.hpp`）：主迴圈相隔 `--pause-limit-ms` 以上沒有執行，就把手上的行情視為無效。

| 誰被暫停 | 做什麼 | 何時恢復 |
| :--- | :--- | :--- |
| `md-gw` | 記錄 `MD_PAUSED`，清空簿，`md_synced` 變成 0，發布 `FLAG_STALE`；積壓的封包只用來接上序號 | 用**暫停之後才要求**的快照重建完成 |
| core | 不接受新單與改單，也撤下[硬體規則](/specs/hw-sw-codesign#hw-stop)；ring 裡在恢復之前收到的行情不讀 | core 讀到 `md-gw` 在恢復之後才收到的雙邊行情 |
| 策略 | 略過恢復之前收到的行情，並照平常的方式通知策略行情失效（`on_market_down`）；計時器觸發的新單與改單帶著過期的時間，由 core 拒絕 | 策略讀到恢復之後才收到的行情 |

另外：

- core 發現 `md-gw` 的心跳停了 `--pause-limit-ms` 以上時，同樣停止開倉。剛接手的 core 也是從等待新行情開始。
- 每筆新單與改單都帶著它所依據的行情或計時器時間。早於上述時間點，或已經超過 `--pause-limit-ms` 的，core 一律以行情過期拒絕（`old_intents` 計數）。帶的時間比現在晚超過 `--pause-limit-ms` 也一樣：策略自己填這個時間，在未來的時間無法說明它是何時決定的。
- core 與策略也不使用收到時間比現在晚超過 `--pause-limit-ms` 的行情。
- core 計算行情年齡時，從 `md-gw` 收到的時間起算，不是從 core 讀到的時間。
- 撤單在這些情況下都照常送出。
- 拒絕的理由隨 `STRATEGY_INPUT` 記錄，`MD_PAUSED` 由 `md-gw` 記錄，所以離線重播的結果相同。
- core 處理每一筆委託時再看一次時間：剛好在一圈的中間被暫停時，那一圈剩下的新單與改單也拒絕。最後還有 ord-gw 的[訂單年齡上限](#order-age)。

**時限。** 預設 200 ms，`--pause-limit-ms N` 可調整（0 為關閉，否則至少 20）。在 8 核 Mac 上量主迴圈兩次執行的最長間隔，每種負載 4 次、每次 15 秒：

| 負載 | `md-gw` | core | 策略 |
| :--- | ---: | ---: | ---: |
| 只有節點（量測時機器上另有編譯） | 153 ms | 182 ms | 151 ms |
| 同時跑 3 個單元測試 | 86 ms | 112 ms | 61 ms |
| 同時跑 8 個單元測試（和完整回歸相近） | 125 ms | 125 ms | 52 ms |

這 180 秒內沒有一次達到 200 ms，達到 100 ms 的共 core 11 次、`md-gw` 7 次、每個策略 1 次。所以 200 ms 在忙碌的機器上很少誤判，又短於必須擋下的 0.3 秒暫停。誤判的影響是暫停開倉，直到新的快照或行情到達；撤單不受影響。訂得更低會較早發現，但 100 ms 在這台機器上每分鐘就可能誤判好幾次。

**機器休眠。** `xproc_now_ns` 使用的硬體計數器在 macOS 休眠時不會一直前進，看不出休眠多久。所以每次檢查也讀 `mach_continuous_time` 與 `mach_absolute_time` 的差（Linux 為 `CLOCK_BOOTTIME` 與 `CLOCK_MONOTONIC` 的差），這個差只在休眠時增加。計數器倒退也視為暫停。這部分只有單元測試，**沒有實際讓機器休眠測試過**；實測的是全部程序一起以 `SIGSTOP` 暫停。

**限制。** 比時限短的暫停不會被發現；期間的行情最多舊這麼多。只有策略被暫停時，core 一直在執行，手上的行情不舊，所以不必等新行情；策略依據新行情送出的單，可能比 core 自己讀到同一筆行情早一點點被處理。程序在 ord-gw 檢查完年齡、還沒寫出去的那一瞬間被暫停時，那一筆仍會在恢復後送出。

`llts_node ctl <tag> status` 會顯示原因與次數：

```text
new orders wait for new market data: the core was paused  pause limit=200 ms  waits: core paused=1 md-gw silent=0  openings refused as decided before=2
  md-gw 0 stood still 1 times, last 1003 ms, longest 1003 ms
  core 0 stood still 1 times, last 1003 ms, longest 1003 ms
```

### 委託簿放不下時（不完整的簿）{#incomplete-book}

`L3OrderBook` 的儲存空間固定：每側最多 256 個價位在 4,096 tick 價格視窗之外，總共 65,536 筆委託。放不下的委託不會進簿，之後的最佳價就可能是錯的，而且單靠增量行情無法補回。因此：

- `add_order`（含改單與 `apply_delta`）放不下時，簿標為 `incomplete()`，直到 `clear()`；`orders_left_out()` 累計筆數。參數不合法或 ID 重複不算，簿仍然正確。
- **`md-gw`**：`GapRecoveryManager` 把它當成缺口處理：立即離開 `BOOK_VALID`、不發布這個封包的結果，走同一條快照補包流程；期間發布 `FLAG_STALE`，core 不接受新單與改單，撤單照常。快照載入後仍放不下就維持 `STALE`，每 200 ms 再要一次快照（每份都是整本簿，不連續要求），等交易所的簿放得下時自動恢復。
- 比已套用行情更舊的快照（在途太久的回應）一律拒收，避免把簿退回過去。
- **單程序管線**（`TradingPipeline`）沒有快照來源：簿不完整後不再呼叫策略，新單與改單以 `RISK_LIMIT` 拒絕，撤單照常，直到 `reset()`。計數為 `incomplete_book_packets()` 與 `incomplete_book_refusals()`。
- 計數：`NodeControl::md_orders_left_out`（放不下的委託）、`md_incomplete_books`（因此重建的次數）、`md_snapshots_not_fitting`（仍放不下的快照），節點結束時的 `summary: md book` 會印出。

::: warning 接合點錯誤 = 靜默錯簿（Silent Book Corruption）
實務上最危險的 Bug 不是程式崩潰，而是「漏套用一筆刪除單」或「重覆套用一筆新增單」，導致本地委託簿出現永遠不會消失的「幽靈掛單（Phantom Liquidity）」。因此接合點演算法必須嚴格保證：**在開始接收 Snapshot 之前就必須先開啟 Incremental 緩衝，且 Snapshot 的 `as_of_seq` 必須落於緩衝區涵蓋範圍之內**，否則必須丟棄並重新發起補包。
:::

---

## 模組 4：`O(1)` L2 / L3 OrderBook

LLTS 的委託簿核心同時支援全逐筆 L3（Order-by-Order）與聚合價位 L2，並設計為對 L1/L2 CPU 快取極度友善：

1. **訂單查詢（Order Lookup，RSK-13）**：開放定址平鋪雜湊表（2 的冪次容量 + **backward-shift 刪除線性探測**，零墓碑堆積），以 `venue_order_id` 映射到 `SlabObjectPool` 內的 `OrderNode`。
2. **同價位時間優先（Price-Time FIFO）**：`PriceLevel` 透過**侵入式雙向鏈表（Intrusive Doubly-Linked List）**串接同價位所有 `OrderNode`，任意委託取消或部分成交皆為 `O(1)` 指標摘除。
3. **最佳價位定位（Best Bid / Best Ask）**：採用 **4,096 tick 固定價梯視窗 + 兩層 64-bit 階層式位元圖（Hierarchical 64-bit Bitmap）**。
   - **視窗內嚴格 `O(1)`**：直接對應單條硬體指令 `std::countl_zero` / `std::countr_zero`；
   - **視窗外退化邊界**：超出 4,096 tick 視窗的極端掛單落入有界 overflow 陣列，必要時觸發零配置原地 `reanchor`（`O(窗大小)`）以維持視窗居中。`reanchor` 不是全搬就是不搬：任一側留在新視窗外的價位多於 overflow 容量（每側 256 檔）時回傳 `false`，簿子維持原狀，新價位先放 overflow，等舊價位減少後再搬。overflow 也滿時 `add_order` 回傳 `false`，該筆委託不進簿。
4. **差分驗證器（Differential Oracle）**：測試套件內建 `std::map` 參考委託簿，對大量隨機事件逐筆比對最優五檔價量與訂單數，要求 **100% 逐筆零差異**。

---

## 模組 5：多策略容器與單次回呼計時 Watchdog（RSK-08，組 C 決議 2）

- **`StrategyGroup<S...>` 多策略容器**（`include/llts/strategy/strategy_group.hpp`）：以 `std::tuple` 持有多個 `StrategyConcept` 策略，由 `GroupHost` 以 fold expression **靜態派發**（零虛擬呼叫）。每個成員有自己的 `StrategyHost`、自己的 `strategy_id` 與獨立的 OMS 子帳本、限額與 STP 身分；回報依 `OrderIdCodec::strategy_id(clord)` 路由回所屬成員。
- **單次回呼計時 Watchdog**：`GroupHost` 以注入的時鐘量測每個成員每次回呼（`on_book` / `on_report` / `on_timer`）的耗時。`WatchdogConfig{budget_ns, max_overruns}`（預設 `budget_ns = 0` 關閉）；連續超時達上限時該成員被**靜音**並對其所有在途單送出撤單（`cancel_all`），其餘成員照常運作。統計見 `member_stats()` / `faults()`。
- **單程序管線**：`TradingPipeline<StrategyGroup<A, B>>` 直接可用，成員 i 的 `sid = cfg.strategy_id + i`；`PipelineConfig::watchdog` 設定預算。
- **多程序節點**：一個策略程序可承載一個群組（`hosted_group<G>`，註冊表名稱如 `momentum_pair`），節點採 `kNodeGroupWatchdog{5 ms, 5}`。程序槽位 p 的成員 i 使用 `sid = p + i·kNumStrategies`（每程序最多 `kMaxGroupMembers = 2` 成員，core 共 `kCoreStrategySlots = 4` 個策略槽位）；core 以 `sid % rings` 綁定意圖 ring，跨 ring 冒用的意圖被丟棄並計入 `foreign_intents`。程序崩潰或卡死時 supervisor 的 `STRATEGY_FAULTED` 會**展開到該程序所有成員 sid** 一併批撤。程序級心跳看門狗（預設 250 ms）維持不變。

---

## 模組 6：Tier 1 同步 Pre-trade 風控（7 項檢查 + 最壞曝險 + STP）

所有委託在離開 `llts-core` 之前**必須同步通過** `InlinePreTradeRisk`（單程序與多程序節點 `MultiStrategyCore` 皆已串接；`PreTradeRiskConfig` / `RiskConfig` 預設 `trading_armed = false` 以貫徹 Fail-Safe Default）。

### 同步 7 項強制風控檢查清單（RSK-01 / RSK-02 / RSK-09 / RSK-12）

| 序號 | 檢查項目 | 檢查公式與不變量 | 違規處置 |
| :--- | :--- | :--- | :--- |
| **1** | **系統與多級急停閘門** | `global_gate == ACTIVE && account_gate && instrument_gate && strategy_gate` | 立即拒絕（`KILL_SWITCH`） |
| **2** | **價格合理性（Fat-Finger Price Collar）** | 限價須落於參考價（BBO 中價）之 `±collar_bps` 內，且不得超出漲跌停 `[lower_limit, upper_limit]` | 拒絕異常偏移報價（`INVALID_PRICE`） |
| **3** | **單筆數量與名目金額上限** | `0 < qty <= max_order_qty` 且 `__int128(price_ticks) * qty <= max_order_notional`（防 64-bit 溢位） | 拒絕胖手指巨量委託（`INVALID_QTY` / `RISK_LIMIT`） |
| **4** | **最壞在途部位曝險（Worst-Case Position）** | 買單：`pos + pending_buy + hw_reserved_buy + qty <= max_long`<br>賣單：`pos - pending_sell - hw_reserved_sell - qty >= max_short` | 拒絕超限開倉（`RISK_LIMIT`） |
| **5** | **滑動視窗頻率限制（Token Bucket / Rate Limit）** | 單位時間委託筆數不得超過策略與風控限流上限 | 拒絕超頻發單（`THROTTLED`） |
| **6** | **跨策略自成交防護（STP）** | 比對同帳戶相反方向之活躍掛單；`InlinePreTradeRisk` 直接拒單（`kRiskRejectSelfTrade`），`MultiStrategyCore` 支援 **`REJECT_INCOMING`**（相當於 CancelNewest）與 **`CANCEL_RESTING`**（相當於 CancelOldest） | 依策略阻擋新單或先撤既有掛單（`SELF_TRADE`） |
| **7** | **行情時效與健康閘門（MD Freshness / `FLAG_STALE`）** | 行情狀態須為 `VALID`（非 `FLAG_STALE` / `md_synced != 0`）且 `now_ns - last_md_ns <= max_md_age_ns` | 拒絕依賴過期行情之新開倉單（撤單永不封鎖） |

::: info 為何「虧損上限」不在 Tier 1 同步 7 項內？（RSK-09 設計理由）
盤中未實現損益（MtM PnL）與 OTR 需依即時行情與成交持續重算，放在每筆委託的同步熱路徑會增加跨快取行讀取。實作中將其移至 **Tier 2 `IntradayRiskMonitor`**，觸發軟限時自動升級為 `LEVEL1_REDUCE_ONLY`、觸發硬限時升級為 `LEVEL2_HARD_FLATTEN` 寫入 Kill Switch，再由 Tier 1 檢查 1 同步生效。
:::

::: danger 風控額度釋放的絕對禁令
- **預扣時機**：`OrderIntent(New)` 通過風控的瞬間即原子計入 `pending_buy` / `pending_sell`。
- **禁止提前釋放**：當策略送出 `Cancel` 使委託進入 `PENDING_CANCEL` 或因斷線／逾時轉入 `UNKNOWN` 時，**嚴禁扣減 `pending_qty`**！唯有收到明確終態或對帳結案後，才精準釋放對應額度。
:::

---

## 模組 7：多層獨立 Kill Switch 與合規防線（位置 × 嚴重度對照，RSK-05 / RSK-06 / RSK-07）

LLTS 將急停體系區分為**執行位置（L1–L6）**與**嚴重度分級（`GlobalKillLevel`）**兩個維度，且預設啟動一律鎖定（`LOCKED_STARTUP` / `trading_armed = false`），授權解鎖不設硬編碼預設 token（必須由操作員或 supervisor 顯式注入非零 token）：

| 位置層級 | 對應實作元件與嚴重度分級 | 節點（`llts_node`）現況 | 獨立性保障 |
| :--- | :--- | :--- | :--- |
| **L1 策略內部** | `IntradayRiskMonitor` 建議 `STRATEGY_KILL` | 單程序 / ChaosNode 驗證；節點由 supervisor 心跳與 core 策略閘門接管 | 僅隔離單策略 |
| **L2 Core 策略／標的／帳戶級** | `MultiLayerKillSwitch` 策略／標的／帳戶閘門 + `MassCancelDirective` | **已接入節點**：`core` 處理 `KILL_SWITCH` 指令，轉入 `InlinePreTradeRisk` 對應閘門 | 策略活死鎖時核心仍可微秒截斷 |
| **L3 Core 全域級** | `GlobalKillLevel`：`LOCKED_STARTUP` / `ACTIVE` / `LEVEL1_REDUCE_ONLY` / `LEVEL2_HARD_FLATTEN` | **已接入節點**：`trading_state`（`LOCKED`/`ARMED`），ARM 經 `CoreArmAuthority` 授權與去重 | 解鎖需驗證 token、版本、對帳、`unknown == 0`、`md_synced` 與 `!oob_kill` |
| **L4 `ord-gw` 出口閘門（OOB）** | `NodeControl::oob_kill`（獨立 sticky 原子字）+ `LEVEL3_OOB_DISCONNECT` | **已接入節點**：`ord-gw` 驗證 `ARMED && !oob_kill`，僅 supervisor / OOB 路徑可寫，`core` 無法覆寫 | 即使 `core` 發生 Bug 狂送新單或重送 ARM，出口閘門仍物理攔截 |
| **L5 硬體 BAR0 + 看門狗** | `HalControlRegisters.kill_switch` + RTL 獨立 1 µs 看門狗（即時優先權） | Phase 5 HAL / Verilator RTL 驗證；`llts_node` 由 core 經 `hwc` 寫 BAR0 Kill 並餵心跳（組 C 決策 6） | 連續滿載 RX 下急停 0 拍等待、看門狗準時觸發鎖死 TX |
| **L6 交易所 COD** | `ExchangeSimulator` 斷線自動撤單（COD） | Phase 2 測試與 ChaosNode 驗證；`llts_node` 模擬器尚未接斷線 COD 路徑 | 主機斷電或網路黑洞的最終外部安全網 |

---

## 模組 8：表驅動亂序容錯 OMS 與跨場 SOR（RSK-03 / RSK-04 / RSK-10 / GW-03）

### 顯式狀態轉移表（11 狀態，對應 `include/llts/exec/order_state_machine.hpp`）

`OrderStateMachine` 定義 11 個狀態（`EMPTY`、`PENDING_NEW`、`WORKING`、`PARTIALLY_FILLED`、`PENDING_CANCEL`、`PENDING_REPLACE`、`FILLED`、`CANCELED`、`REJECTED`、`REPLACED`、`UNKNOWN`），每筆委託同時間只允許一次在途改單或撤單（`PENDING_CANCEL`/`PENDING_REPLACE` 期間再改撤會在本地回傳 `THROTTLED`）。單程序管線與多程序節點現在共用同一個 `core::TradingCore`（`MultiStrategyCore`），皆支援原生 `NEW` / `CANCEL` / `REPLACE`（組 C 決議 1、2；改單預扣預設非原子，最壞同時預扣舊單與新單剩餘量，見 RSK-10），且皆已實作 `LINK_DOWN` / `ACK_TIMEOUT` → **`UNKNOWN`**（保留曝險不釋放）：

```mermaid
stateDiagram-v2
    [*] --> PENDING_NEW: "Risk OK & Sent"
    PENDING_NEW --> WORKING: "NEW_ACK"
    PENDING_NEW --> PARTIALLY_FILLED: "PARTIAL_FILL (早到容錯)"
    PENDING_NEW --> FILLED: "FULL_FILL (早到容錯)"
    PENDING_NEW --> REJECTED: "NEW_REJECT (釋放全額)"
    PENDING_NEW --> UNKNOWN: "LINK_DOWN / ACK_TIMEOUT (保留額度)"

    WORKING --> PARTIALLY_FILLED: "PARTIAL_FILL"
    WORKING --> FILLED: "FULL_FILL (釋放殘額)"
    WORKING --> PENDING_CANCEL: "CANCEL_SENT (不釋放額度!)"
    WORKING --> PENDING_REPLACE: "REPLACE_SENT (預留最壞差額)"
    WORKING --> UNKNOWN: "LINK_DOWN / ACK_TIMEOUT (保留額度)"

    PARTIALLY_FILLED --> PARTIALLY_FILLED: "PARTIAL_FILL (去重 exec_id)"
    PARTIALLY_FILLED --> FILLED: "FULL_FILL"
    PARTIALLY_FILLED --> PENDING_CANCEL: "CANCEL_SENT (不釋放額度!)"
    PARTIALLY_FILLED --> PENDING_REPLACE: "REPLACE_SENT"
    PARTIALLY_FILLED --> UNKNOWN: "LINK_DOWN (保留額度)"

    PENDING_CANCEL --> PENDING_CANCEL: "PARTIAL_FILL (競態成交: 維持 PENDING_CANCEL!)"
    PENDING_CANCEL --> FILLED: "FULL_FILL (競態全成: 終態)"
    PENDING_CANCEL --> CANCELED: "CANCELED (釋放剩餘 leaves_qty)"
    PENDING_CANCEL --> WORKING: "CANCEL_REJECT (cum_qty == 0)"
    PENDING_CANCEL --> PARTIALLY_FILLED: "CANCEL_REJECT (cum_qty > 0)"
    PENDING_CANCEL --> UNKNOWN: "LINK_DOWN / ACK_TIMEOUT (保留額度)"

    PENDING_REPLACE --> REPLACED: "REPLACED (舊單終態，新 ClOrdID 轉 WORKING/PARTIALLY_FILLED)"
    PENDING_REPLACE --> WORKING: "REPLACE_REJECT (cum_qty == 0)"
    PENDING_REPLACE --> PARTIALLY_FILLED: "REPLACE_REJECT (cum_qty > 0)"
    PENDING_REPLACE --> FILLED: "FULL_FILL (競態全成)"
    PENDING_REPLACE --> UNKNOWN: "LINK_DOWN / ACK_TIMEOUT (保留額度)"

    UNKNOWN --> WORKING: "對帳確認仍掛單"
    UNKNOWN --> PARTIALLY_FILLED: "遲來 PARTIAL_FILL"
    UNKNOWN --> CANCELED: "遲來 CANCELED / 對帳確認已撤"
    UNKNOWN --> FILLED: "遲來 FULL_FILL"
    UNKNOWN --> REJECTED: "遲來 REJECTED / Ghost 結案"
```

- **冪等去重**：同一筆成交不論由閘道、drop copy 或補送來幾次，都只計一次，見 [ExecID 重複使用](#exec-reuse)。
- **撤單與改單交錯**（`tests/test_order_change_races.cpp` 逐一驗證）：
  - 撤單一律送給「還活著的那張單」：以已被 `REPLACED` 的舊 ID 撤單，core 沿改單鏈轉送給最後的後繼單；以尚未確認的後繼 ID 撤單，記在原單上，等改單有結果再送。只有整條鏈都已終結時才不送。
  - `CANCEL_REJECTED` 可能回答撤單，也可能回答改單。core 送給策略時，改單被拒一律以 `exec_id` 帶後繼 ID，撤單被拒則為 0；宿主只在後繼 ID 相符時才清掉改單在途標記，因此 core 自己發的撤單（批撤、急停、STP）被拒不會被誤認成改單失敗。
  - 交易所以後繼 ID 回 `REJECTED`（或 `CANCEL_REJECTED`）等於拒絕這次改單：core 先轉成「原單的改單被拒」再記帳與通知策略，原單在 core 與宿主兩邊都保持在場。連續拒單熔斷仍依交易所原始回報計數。交易所先確認後繼 ID（`NEW_ACK`）不算改單完成，因為之後仍可能拒絕：core 與宿主都繼續等 `REPLACED`，或能證明改單已完成的回報（後繼單的成交、撤單）。ord-gw 的訂單檢視同樣處理：被拒的後繼單離場，原單可以再改單。
  - ord-gw 送出訊息後、從 ring 移除前崩潰，重啟後會重讀同一筆意圖。重讀到自己已送出的 `REPLACE`（後繼單編號已在檢視內）時，不再送出，也不回報拒絕：交易所可能已經改單，結果由交易所回報或重啟後的對帳決定；這項判斷先於「對帳完成前退回新單與改單」與過期檢查，計入 `gw_reread_replaces[v]`。重讀的 `NEW` 依下一項處理；重讀的 `CANCEL` 會再送一次，沒有害處。
  - 交易所或 ord-gw 以 `DUPLICATE_ORDER` 拒絕一筆 `NEW`，拒絕的是重複送出的第二筆（例如 ord-gw 重啟後重讀），不是已經持有該 ID 的原單：core 與 ord-gw 的檢視都不結案、不釋放曝險，也不通知策略。原單本身從未得到回答時同樣不猜測，等 ack 逾時後以對帳決定；仍計入連續拒單熔斷。沒有啟用 ack 逾時的單程序管線無法對帳，照舊結案。
  - core 自己取消沒送成的改單時，一定回覆策略一筆改單被拒：WAL 沒有空間而不送出（`TRADING_LOCKED`），或對帳發現閘道從未收到（`NO_ROUTE`）。策略因此可以再次異動原單。WAL 沒有空間而不送出的新單同樣回覆 `REJECTED`（`TRADING_LOCKED`）。
  - 對帳只還原「對帳請求送出時就已在途」的改單。對帳期間送出的改單排在請求後面，快照裡沒有後繼單是正常的，仍視為在途。
  - 送出後 5 秒沒有任何回應的新單、改單、撤單都轉為 `UNKNOWN` 並觸發對帳。撤單從 core 實際送出的那一刻計時：排在改單後面的撤單，從改單有結果、真正送出時起算；委託先前或稍後收到的 `NEW_ACK` 不會停掉撤單的計時。逾時的撤單可能已遺失，對帳確認委託仍在交易所時再送一次；交易所已經撤掉則直接結案。所有撤單都經由 `MultiStrategyCore::send_cancel` 送出，計時起點只在該處設定。
  - 逾時檢查在處理策略意圖時進行（最多每 100 ms 一次）。策略沉默、被急停、被隔離、或已下膛時沒有意圖，core 主迴圈自行查看：200 ms 沒有檢查過而且真的有委託逾時，才寫入一筆沒有意圖的時鐘紀錄並套用。這種紀錄只推進逾時，不計入策略的意圖數、速率額度或行情時間；沒有逾時的委託就不寫，因此沉默期間 WAL 不會增長。與交易狀態、反壓無關。
  - 因[訊息上限](#message-limits)而被 ord-gw 扣住的撤單還沒有送出，不算逾時。策略沉默時，core 在扣住期間每隔逾時的四分之一（1.25 秒）寫一筆時鐘紀錄，把撤單的計時往後移；否則撤單剛送出、答覆還在路上時，就可能被誤判為遺失。
  - 對帳進行中才發現的逾時，是在查詢之後才送出的委託，不在這次對帳的範圍內：該 venue 保留待對帳標記，等目前的對帳結束、或 session 恢復後，立即再對帳一次。標記只在新的對帳開始時清除。
  - 看門狗隔離策略時（`StrategyHost::cancel_all`），改單在途的單也送出撤單；core 依上述規則送給改單後存活的那張單。
- **跨場 SOR（`SmartOrderRouter`，GW-03）**：目前實作為**跨場路由**（在 OUCH 場與 FIX 場之間依延遲、手續費與連線健康度選擇被動／主動路徑）；同交易所多條 Session 的 **Session Striping** 尚未實作，列為待辦。

---

## 模組 9：QSBR 多槽 RCU 非阻塞控制面（RSK-11）

盤中調參不可使用讀寫鎖。實作採用 **QSBR 多槽 `RcuParamStore`（預設 4 槽，`include/llts/control/rcu_param_store.hpp`）** 而非最初草案的 2 槽 ping-pong：
- **為何改為 QSBR 多槽**：2 槽 ping-pong 在讀者尚未離開舊槽時無法安全覆寫；4 槽搭配靜默期（Quiescent-State-Based Reclamation）epoch 追蹤，可徹底避免 ABA 與讀者滯留覆寫問題。
- **控制指令現況**：Phase 2 `ControlPlane`（`include/llts/control/control_plane.hpp`）定義了獨立的 `ControlOpCode` / `ControlRequest` / `ControlAppliedRecord` 並驗證冪等與版本檢核；多程序節點則透過 canonical `ControlCommand`（`cc` / `sc` Ring）執行授權 ARM/DISARM/KILL/RECONCILE。組 C 決策 7：節點的操作員入口為本地 CLI `llts_node ctl`，經 `llts-ctrl` 簽署後送入 `cc`，core 對每筆 ctrl 指令回覆 `APPLIED`/`IGNORED`/`REJECTED`（見[多程序拓撲](/architecture/process-lifecycle)）；`ControlPlane` 與 RCU 參數更新接入節點、RBAC 與 gRPC 遠端介面延後至 Linux 階段。

---

## 模組 10：`mmap` Journal、對帳與 Hot Standby Fencing（JRN-04 / GW-01 / SUP-04）

### Event Journal 持久化策略對照（JRN-04）

::: tip 多程序節點的現況
`llts_node` 的 WAL 由 core 單一寫入者經有界 ring 交給 journald，group commit（`msync` + `fsync`）後才釋放 ring；行情由 md-gw 獨立記錄。反壓、GAP、崩潰恢復與離線重播的完整契約見[核心 WAL 反壓與混合 Journaling](/specs/journal-backpressure)。以下兩種模式描述的是 `MmapSegmentedJournal` 本身的能力與 Phase 2/4 的單程序實驗。
:::

- **預分配 `mmap` 滾動分段（預設模式）**：順序寫入分段檔，提供 `kill -9` 安全（資料已進入 OS page cache）；機器瞬間斷電可能遺失尚未 `msync` 之尾端，開機以對帳補齊。背景 `msync` flusher 類別已實作於 `MmapSegmentedJournal`（於 Phase 2 測試驗證）。
- **嚴格 WAL 模式（`StrictWal`，對照實驗模式）**：強制每筆 `OrderIntent` 完成 `fdatasync` 才放行送單——**此模式本質上會對快路徑產生磁碟反壓（刻意作為對照實驗以量化持久化與尾延遲取捨）**，僅用於 Phase 2 基準與 `ChaosNode`（S10），不作為多程序節點熱路徑預設。

### 訂單年齡上限（ord-gw）{#order-age}
session 斷線、對帳中或 ord-gw 重啟時沒有人讀訂單環，環裡的訂單會留到恢復之後；它們的價格屬於已經過去的行情。因此 ord-gw 送出 `NEW` 與 `REPLACE` 前檢查 `now − header.ts_ns`（觸發決策的行情或計時器時間）：

- 超過上限就不送。`NEW` 回 `REJECTED`，`REPLACE` 回原單的 `CANCEL_REJECTED`，原因都是 `RISK_LIMIT`（與 core 的行情過期檢查相同）；原單維持在場，策略依最新行情重新決定。
- `CANCEL` 不受限，永遠送出。
- 沒有時間戳（`ts_ns = 0`）視為過期。
- 時間比現在**晚**超過上限也視為過期：計數器倒退過，或策略填錯時間，都無法知道訂單真正的年齡。稍微晚一點是正常的。
- 重新登入（或 ord-gw 重啟）後，對帳完成之前讀到的 `NEW` 與 `REPLACE` 一律視為過期，與年齡和上限設定無關，見[委託連線斷線與自動重新登入](#session-relogin)。
- 上限由 `llts_node supervisor --max-order-age-us N` 設定，0 為關閉。預設 **20,000 µs（20 ms）**：比最短的斷線演練（30 ms）短，斷線前留下的訂單一定過期；又高於正常交易的訂單年齡。實測 8 核 Mac、關閉上限跑 12 秒：預設模式約 57,000 筆最大 0.9 ms；`--spin`（忙等程序多於核心）約 60,000 筆最大 20.4 ms，也就是只有極端排程延遲才會拒單，而那時的價格也確實過時了。機器很忙時可調高。
- 計數：`NodeControl::gw_too_old_rejects`（拒送筆數）與 `gw_sent_age_max_ns`（實際送出的最大年齡），節點結束時的 `summary: order age` 會印出。
- 這些拒單的回報帶 `FLAG_STALE`：訂單沒有到過交易所，因此不計入 `--reject-breaker` 的連續拒單，也不會讓計數歸零。

### 委託連線斷線與自動重新登入 {#session-relogin}
委託連線斷線後，ord-gw 會自己重新登入，不需要重啟程序。流程固定，前一步沒完成就不會進到下一步：

1. **發現斷線。** FIX：1.2 秒沒收到訊息就送 `TestRequest`，再 1 秒沒回應即視為斷線；對方送 `Logout` 也算。OUCH：對方送 End of Session、拒絕登入，或[超過 15 秒沒有任何訊息](#ouch-silence)。
2. **重新登入。** 斷線後 100 ms 送出登入；沒有回應就隔 1、2、4 秒再試，之後每 5 秒一次。登入後不到 10 秒又斷線時，間隔從上次的長度接著算，不會對反覆斷線的對方連續登入。
3. **處理序號（FIX）。** 序號接續使用。斷線期間漏收的回報由對方補送；我方送出過的 `NEW`、`REPLACE`、`CANCEL` **一律不補送**，不論對方要求哪個範圍、是不是同一條連線送的，只以 GapFill 補上序號：價格已經過時，而且對方可能重啟過、忘了已經收過這些單。
4. **對帳。** core 向交易所查詢場上委託，遺失的訂單結案，還需要的撤單重送。漏收的回報補齊之後才算完成。
5. **恢復新單。** 對帳完成前，這條連線的 `NEW` 與 `REPLACE` 一律退回（回報與[訂單過期](#order-age)相同）；撤單照常。

**FIX 序號過低時停止，不重試。** 對方的序號比預期小、又沒有宣告重置，表示對方的紀錄重新開始過。閘道送出 `Logout` 並關閉連線：這則訊息（包括 `ResendRequest`）與之後的內容都不處理，也不會自動登入。每次登入都會讓對方的序號前進，一直重試最後會碰巧對上，漏掉的訊息就不會被發現。

**對方可以用兩種方式宣告重置。**

- `Logon` 帶 `ResetSeqNumFlag=Y`：雙方都從 1 開始。
- `SequenceReset-Reset`：對方的序號只能往上跳；要求往下視同序號過低。

**連線沒斷、也要重新對帳的情況。** 對方要求補送這條連線上送過的單，或在連線中途重置序號，代表有訊息不會再到了。閘道比照重新登入：計入 `lost`、退回新單，等 core 對帳完成才恢復。

#### 交易所重啟 {#venue-restart}

交易所重啟後，場上的委託全部消失。連線若經過負載平衡器，閘道不會收到斷線通知，所以處理方式只看對方送來的內容：

| 對方的狀況 | 閘道的處理 | 需要人工 |
| :--- | :--- | :--- |
| FIX，以 `ResetSeqNumFlag=Y` 回覆登入 | 沒回應約 2.2 秒後判定斷線，重新登入、對帳、恢復 | 否 |
| FIX，序號接得上，但要求從頭補送 | 只補序號，立即對帳後恢復 | 否 |
| FIX，序號從 1 開始且沒有宣告 | 連線停止，原因是序號過低 | 是 |
| OUCH，回覆 End of Session | 重新登入、對帳、恢復 | 否 |
| OUCH，沒有任何回應 | [15 秒後](#ouch-silence)判定斷線，重新登入、對帳、恢復 | 否 |

對帳時，交易所已沒有的單以 ghost 結案，在那之前曝險都保留。重啟前的成交已在 core 的帳本裡，不受影響；重啟後的成交即使重複使用先前的 `ExecID`，只要是別張單的成交就照常計入，見 [ExecID 重複使用](#exec-reuse)。

**需要人工時的步驟。**

1. `ctl <tag> status` 顯示 `reason: venue sequence number too low, needs an operator`。節點輸出另有一行，寫出收到與預期的序號。
2. 聯絡交易所，確認它的序號為什麼重新開始，再選一種做法：
   - **對方能恢復原本的序號，或會在登入回覆帶 `ResetSeqNumFlag=Y`**：請對方處理後，結束該閘道程序（`kill` 狀態中 `ord-gw` 的 pid），supervisor 會重新啟動它並登入一次。漏掉的回報有機會補送，優先採用。
   - **對方請我方重置**：執行 [`ctl <tag> reset-seq FIX`](#reset-seq)，不必結束程序。

這段期間另一條連線照常交易；FIX 上未確認的單維持 `UNKNOWN`，持續占用風控額度。如果 core 剛好在這時接手，`TRADING` 會維持 `LOCKED`，直到兩條連線都恢復。

**交易所遺失成交記錄時。** 對帳只比對場上委託，不比對成交，所以不會報錯，部位以 core 的帳本為準。模擬交易所重啟後，`venue_net_fill` 從 0 開始，和 core 的部位差了重啟前的成交，這會造成兩個結果：

- 節點結束時的 `summary: core_pos=… venue_net=…` 兩個數字不同。
- supervisor 記錄 `POSITION DIFFERENCE`，狀態顯示 `NOT ACCEPTED`。交易照常，但之後若發生 [WAL 反壓](/specs/journal-backpressure#position-diff)，節點會停在 `CANCEL_ONLY`，直到操作人員核對部位並以 `ctl <tag> accept-diff` 確認。可以提前確認。

**行情。** 行情序號同樣會從頭開始，處理方式見[行情重新開始](#feed-restart)。

**看哪一條連線斷了。** `llts_node ctl <tag> status` 每條連線一行：

```text
session OUCH UP for 48.2 s  last message 0.0 s ago  lost=0  ok
session FIX  DOWN for 3.3 s  last message 5.5 s ago  lost=1  login attempts=2  reason: venue stopped answering
```

supervisor 也會在斷線、斷線超過 5 秒（之後每 30 秒）與恢復時各記錄一次。任何一條連線斷線時，熱備接手的 core 會等它恢復並對帳，這段期間 `TRADING` 維持 `LOCKED`。

#### OUCH 對方沒有回應 {#ouch-silence}

OUCH 走 SoupBinTCP，沒有 `TestRequest`。協定的做法是雙方閒置 1 秒就送一次心跳，太久沒收到任何訊息就當作斷線。閘道照這個規則：連續 **15 秒**沒收到任何訊息（心跳也算訊息），就判定斷線，原因顯示 `venue stopped answering`，接著重新登入、對帳。對方停頓不到 15 秒時，連線不會中斷，恢復後繼續使用。

- **為什麼是 15 秒。** 這是 SoupBinTCP 規格建議的值，等於連續漏掉約 15 次心跳，機器短暫忙碌不會誤判。誤判的代價是多一次登入與對帳，那段時間這條連線不能送新單。
- **等待期間的風險。** 判定斷線之前，新單仍會送往這條連線。沒有回應的委託在 5 秒後轉為 `UNKNOWN`，持續占用風控額度。
- **調整。** `llts_node supervisor --ouch-silence-ms N`，最小 2000，更小的值會拒絕啟動，因為對方每秒才送一次心跳。
- **只計算閘道自己有在執行的時間。** 閘道每 100 ms 檢查一次，每次最多累計 200 ms。閘道被暫停或排不到 CPU 時，對方送來的訊息可能還沒讀，這段時間不算對方沒有回應。

#### 由我方重置 FIX 序號 {#reset-seq}

`ctl <tag> reset-seq FIX [--force] [--operator N]` 讓閘道以 `ResetSeqNumFlag=Y`、序號 1 重新登入，不需要結束程序。系統不會自己這樣做。

::: warning 重置前先想清楚
交易所已送出、我方還沒收到的回報，重置後**無法再補送**。
:::

| 重置後的對帳 | 內容 |
| :--- | :--- |
| 補得回來 | 哪些委託還在場上。已不在場上的單結案並釋放曝險，還需要的撤單重送 |
| 補不回來 | 閘道與 drop copy 都沒收到的成交。對帳不比對成交，部位會少算 |

**步驟。**

1. 和交易所確認雙方都同意重置。
2. 執行 `ctl <tag> reset-seq FIX`。指令會先列出上面的後果，再等待結果，最多約 7 秒。
3. 結果是 `done` 時，閘道先對帳，完成後才送新單。送過的委託一律不補送；對帳完成前，未確認的單持續占用風控額度。
4. 用 `ctl <tag> status` 查看部位差額，並和交易所核對部位。

**連線正常時會拒絕**，因為重置會放棄還在路上的回報。確定要做才加 `--force`；連線會中斷一次，之後照常對帳。

| 結果 | 閘道的狀態 | 結束碼 |
| :--- | :--- | :--- |
| `done` | 對帳後恢復交易 | 0 |
| `FAILED, venue refused the sequence reset`：對方回 `Logout` 或 `Reject` | 停止，不再登入 | 4 |
| `FAILED, venue did not answer the sequence reset`：5 秒內沒有回應（閘道自己被暫停的時間最多算 1.25 秒） | 停止，不再登入 | 4 |
| `FAILED, venue did not confirm the sequence reset`：登入回覆不帶 `ResetSeqNumFlag=Y`，無法確定對方的序號 | 送出 `Logout` 後停止，不再登入 | 4 |
| `FAILED, the gateway restarted before the venue answered` | 新程序以舊序號登入一次 | 4 |
| `refused`：連線正常，或上一次重置還沒有結果 | 不變 | 4 |
| 閘道沒有回應，沒有送出任何訊息 | 不變 | 5 |
| 目標或參數錯誤；`OUCH` 沒有自己的序號可重置 | 不變 | 1 |

失敗時保留重置前的序號，問題排除後可以再執行一次。停止期間另一條連線照常交易；但 FIX 上結果不明的單仍算場上掛單，市價越過它的價位時，另一條連線的反向新單會因自成交防護被拒絕。

操作人員編號、時間（UTC）、重置前後的下一個序號與結果都會寫進 supervisor 記錄；`ctl <tag> status` 顯示最近一次：

```
session FIX sequence reset by operator 7 at 2026-12-25T06:40:12Z: done; next numbers out=812 in=1450 -> out=2 in=2
```

#### ExecID 重複使用 {#exec-reuse}

交易所重啟後可能從頭編 `ExecID`。只比編號的話，新成交會被當成重複而丟掉，部位因此少算。core 在編號（依交易所區分）已經出現過時，會再比對訂單與內容：

| 情況 | 處理 |
| :--- | :--- |
| 同一張單，內容相同 | 重複，不再計入。改單前後的所有單號都視為同一張單 |
| 另一張單，屬於同一個交易所，而且剩餘數量足夠 | 新的成交，計入部位。兩筆成交都記住，之後任何一筆再送來都不重複計 |
| 同一張單，但數量、價格、方向或剩餘數量不同 | 衝突，**不計入**並告警。可能是重用編號，也可能是交易所更正成交 |
| 訂單紀錄已回收、屬於另一個交易所，或超過該單剩餘的數量 | 衝突，**不計入**並告警 |

- 我方單號不會重複使用，所以單號不同就一定是另一筆成交。不以會話或交易日區分，因為重新連線後，補送與 drop copy 仍會送來先前會話的成交。
- 任一來源沒有提供的欄位不拿來比較。OUCH 的成交回報沒有方向，就是這種情況。
- 已結案的單，剩餘數量以「交易所可能已經成交、core 還沒看到」的數量計算，不當成 0。

有衝突時，部位可能少算那幾筆。狀態會一直顯示次數與最近一筆兩邊的內容，core 換手或重新啟動後仍在：

```text
EXEC ID CONFLICT: 1 fill(s) NOT counted, the position may be wrong by them. Last 3 s ago: OUCH ExecID 7, same order, other content: before order 281474976710664 BUY 3 at 100010, 7 left; now order 281474976710664 BUY 4 at 100010, 6 left (not counted)
```

請向交易所核對這筆成交。漏計的部分也會出現在[部位差額](/specs/journal-backpressure#position-diff)，而且先前的確認會失效。

**容量。** core 記住 65,536 個編號。附近沒有空位時，最早占用該位置的編號會被淘汰，狀態的 `ids no longer remembered` 會增加。被淘汰的成交若之後再送來，會被當成新成交：該單已沒有剩餘數量時不會多計，還有剩餘時會重複計入，並出現在部位差額。單日成交接近這個數量時應加大 `kDedupCap`。

### 帳戶與連線的訊息上限 {#message-limits}
交易所限制每個帳戶、每條連線每秒可以送多少筆訊息，超過就拒收。節點可以分別設定兩個上限，新單、改單、撤單都計入。**預設不限**，此時決策和沒有這個功能時完全相同，延遲的 P50、P99、P99.9 也不變（單程序平均約多 0–4 ns，視編譯器排列程式碼的位置而定）。

```sh
# 帳戶與每條連線各 200 筆/s；策略 0 自訂 100 筆/s，策略 1 分到剩下的 60 筆/s
./build-release/llts_node supervisor --account-rate 200 --venue-rate 200 --strategy-rate 0=100
```

| 選項 | 預設 | 說明 |
| :--- | :--- | :--- |
| `--account-rate N` | 0（不限） | 整個帳戶每秒最多 N 筆，兩條連線合計；最大 4096 |
| `--venue-rate N` | 0（不限） | 每條連線每秒最多 N 筆 |
| `--cancel-reserve PCT` | 20 | 上限中只給撤單使用的比例；兩種上限都套用，無條件進位 |
| `--rate-window-us N` | 1010000 | 計數的時間長度，至少 1 秒 |
| `--cancel-drain-ms N` | 10000 | [正常停止](/architecture/process-lifecycle#停止節點)時，最多等多久讓全部撤單送完並確認 |
| `--strategy-rate [SID=]N[:BURST]` | 平分 | 單一策略的新單與改單速率 |

完整的啟動範例：`examples/node_message_limits.sh`。

**怎麼計數。** 上限 N 就是 N 個名額，每個名額用過之後要等滿一個計數時間才能再用，所以任何連續 1 秒內都不會超過 N 筆。常見的 token bucket 做不到：每秒 200 筆、burst 10 的設定，1 秒內最多會送出 210 筆。計數時間比 1 秒多 10 ms，用來吸收網路延遲的變動，代價是實際上限約每秒 198 筆。如果到交易所的延遲變動超過 10 ms，要把 `--rate-window-us` 調高。

**在兩個地方檢查。**

| | core | ord-gw 出口 |
| :--- | :--- | :--- |
| 新單、改單沒有額度 | 以 `THROTTLED` 退回並附上可以重試的時間；開啟[宿主排隊](/guide/strategy-dev#order-queue)的策略到時自動重送 | 先留住，之後依序送出 |
| 撤單沒有額度 | 照常交給閘道，並先登記它會用掉的名額；這段期間不放行新單與改單 | 排隊，一有額度就先送 |
| 計數存在 | WAL 與快照，重播可以重算 | 共享記憶體，兩個閘道共用帳戶的名額 |

core 決定的時間和實際送出的時間不同：閘道停頓後，積下來的訂單會擠在同一秒送出。所以出口要再檢查一次。出口的名額不會因為 core 重啟、熱備接手或閘道重啟而補滿。整個節點重新啟動時不知道之前送過什麼，視為名額剛用完，前一個計數時間內不送單。

**撤單不會因為上限而遺失。**

- 撤單可以使用全部名額，新單與改單不能動用撤單的保留量。
- 等待中的撤單依決定的先後送出。閘道會越過被留住的新單與改單，先處理後面的撤單。兩條連線搶帳戶額度時，撤單也優先於另一條連線的新單。
- 等待的順序記在共享記憶體，閘道當掉重啟後照原順序繼續。
- 要撤的新單還留在閘道時，直接取消，不送交易所。
- 斷線期間累積的撤單，重新連線後先和交易所核對，已經結束的委託不再送撤單，不浪費額度。
- 撤單的 ACK 逾時從預計送出的時間起算；仍在閘道排隊的撤單不算逾時。已經送出、沒有回應的撤單仍會逾時。
- 正常停止會先等撤單送完並確認，最多等 `--cancel-drain-ms`。超過時逐筆列出沒有確認的委託，以結束碼 6 結束；這些委託可能仍在場上。

**看現在的狀態。** `llts_node ctl <tag> status` 有上限時多一行，例如 422 筆撤單在等待，約 5 秒後送完：

```text
limits: account=100/s connection=100/s  cancels unsent=422 (OUCH=422 FIX=0) all_sent_in_ms=5035  orders held back=0
```

撤單等超過 0.1 秒時，supervisor 也會每秒記錄一次未送出的筆數與預計送完的時間。

**每個策略的份額。** 啟動時檢查，放不下就印出原因並拒絕啟動：

- 可以分配的額度是帳戶與單一連線上限各自扣掉撤單保留量之後，較小的那一個。200 筆、保留 20% 時是 160 筆。要用單一連線的額度檢查，是因為 SOR 可能把所有訂單送到同一條連線。
- 每個策略以「速率 + burst − 1」計算，因為 burst 會在同一秒內多送出這麼多。
- 沒有設速率的策略**平分剩下的額度**，burst 為 1；啟動時印出每個策略分到多少。
- 分不到至少 1 筆，或明確設為 0（不限），都拒絕啟動。
- 開啟硬體快路徑時，先扣掉 6 筆（計數時間改變時跟著改變）。每次上膛前先占住一個名額，因此硬體自己送出的單也不會超過上限。

**和其他機制的關係。**

- 新單與改單在閘道留住的時間也計入[訂單年齡上限](#order-age)，超過 20 ms 就拒送並回報。
- 因為上限而退回或過期的訂單，不計入 `--reject-breaker` 的連續拒單。但如果把 `--max-order-age-us` 調高，留住較久才送出的 `POST_ONLY` 單可能已經穿價而被交易所拒收，這種拒單會計入。
- 對帳請求會等前面留住的訂單處理完，比較的仍是同一時刻的狀態。
- FIX 對方要求補送時[只補序號](#session-relogin)；對帳後還需要的撤單以新訊息重送，並計入額度。

**限制。**

- 登入、心跳、查詢等管理訊息不計入。
- 同一個帳戶若有別的系統也在送單，節點無法得知，要自行調低上限。
- 回測會計算額度，但不模擬撤單延後。

### 三方對帳：core 帳本 × ord-gw 視圖 × 交易所 Open Orders + Drop Copy（GW-01，組 C 決議 3）
- **Phase 2 單程序 / `ThreeWayReconciler`**：已完整實作並以 1,000 次 `kill -9` 驗證 **Local vs Venue Open Orders vs Drop Copy** 三方對帳（Missing Fill 補帳、Orphan 撤單、Ghost 結案）。
- **多程序節點（`llts_node`）**：每次 `RECONCILE_REQUEST`（Stage 4、閘道重連、ack 逾時、反壓恢復）時：
  1. `ord-gw` 暫停處理後續委託，經查詢管道（`vq<v>` → `vr<v>`）向交易所查詢 **Open Orders**。exchange-sim 先處理完該閘道已寫入的所有委託，再回傳快照與快照當下的**出站串流位置 `out_pos`**。
  2. `ord-gw` 繼續處理回報，直到讀取位置到達 `out_pos`。此時交易所在快照前送出的每一筆回報都已排在 core 的 `ex` ring 中，接下來送出的快照列與 core 帳本描述的是**同一時刻**（不會把「快照前已成交、回報尚未到」的單誤判為 ghost）。
  3. 三方比對：
     - **交易所列**送給 core：core 收養並撤掉自己沒有的單（orphan）。
     - **只在視圖、交易所不認得**的活單（寫入視圖但未上線）：`ord-gw` 在視圖中以 `REJECTED` 結案且不回報，core 將其當成 ghost 結案。
     - **只在交易所、不在視圖**的單（例如其他 session 留下的殘單）：加入視圖，讓 core 的撤單可以送出。
     - core 活單的剩餘量若**多於**交易所，代表漏收成交，計入 `core_recon_leaves_breaks`。
     - **改單在途、交易所只剩後繼單**：代表 `REPLACED` 遺失。core 依遺失的回報補完改單（原單結束、後繼單接手），並把 `REPLACED` 交給策略，不把原單當 ghost。等在改單後面的撤單改送後繼單。只處理對帳開始時就在途的那筆改單。
       - 後繼單的剩餘量取「帳本」（改單後總量 − 已成交量）與「交易所」兩者**較大**的一個，曝險不會低估；兩者不同時計入 `core_recon_leaves_breaks`。帳本算出 0 而交易所仍有時，後繼單照樣維持在場、可以撤。
       - 比對前先套用 drop copy ring 中已到的成交，快照之後才到的成交會再從剩餘量扣除，不會扣兩次。
       - 原單與後繼單**同時**在快照中是不應發生的狀況：兩張都不關閉，兩邊的曝險都保留，計入 `core_recon_leaves_breaks`；改單仍算在途，再次逾時就重新對帳。
       - 重啟與熱備從 WAL 中交給策略的 `REPLACED` 得到同樣的結果。
     - **core 已結案、交易所仍在場**：代表 core 結案有誤。比照 orphan，重新納管並立即撤單（寫入 `ADOPT_ORDER`，重播、重啟與熱備結果相同）。
       - 只採用回覆本次請求的快照列：每一列帶有請求編號，較早請求遲到的列一律略過。
       - 對帳開始後才因成交或撤單結案的單，是快照較舊造成的正常時間差，不處理。
       - 對帳期間才收到的成交，先從交易所的剩餘量扣除再比較；扣完為 0 就不再納管。
       - 剩餘量同樣取帳本與交易所較大的一個。帳本較多的部分，是交易所已成交而 core 還沒看到的數量，計入 `core_recon_unseen_qty`，並在 core 的 stderr 印出單號與兩邊的剩餘量。
       - 有在途改單的單不算已結案，只適用上面的後繼單規則，兩條規則不會同時處理同一張單。
  4. 查詢 1 秒未回應就重送（fail closed：core 維持對帳中，不會上膛）。
  5. ord-gw 在對帳途中崩潰時，core 的請求可能已被它取走。supervisor 等新的 ord-gw 登入後，一律再要求 core 對帳一次，啟動、熱備接手與反壓恢復期間也一樣。core 以新的請求編號重新開始，舊答案的列與結束標記編號不符，不會採用。
- **Drop Copy 進 core**：exchange-sim 把每筆客戶成交以 canonical `ExecutionReport` 寫入每個 venue 一條的 `dc<v>` ring（與閘道回報同一個 venue 命名空間的 `exec_id`）。core 寫入 WAL（`DROP_COPY`），再依同一套規則套用：訂單是該 venue 的活單、且 `exec_id` 尚未出現過時，直接套用並通知策略；之後閘道送來同一筆時以 `exec_id` 去重，**不會第二次通知策略**。改單的後繼單還沒收到 `REPLACED` 時也會套用：後繼單有成交就證明改單已完成，所以先完成改單再記成交，晚到的 `REPLACED` 會被忽略；即使 `REPLACED` 與成交回報都隨連線遺失，對帳後的部位仍然正確。只有成交能這樣證明改單，後繼單被拒時原單維持有效。未知 / 其他 venue 的單則交給閘道路徑與對帳處理。
- **已結案的單後來才成交**：不論 core 以什麼方式結案（ghost、撤單、改單被拒的後繼單），閘道或 drop copy 送來的成交都計入帳戶與策略部位，以 `exec_id` 去重，且不超過該單未成交的數量；單子本身維持結案。計入 `core_late_fills`。
- 重播（`llts_node replay`）與 core 崩潰恢復都會重新套用 `DROP_COPY` 紀錄。
- **觀測**：`gw_recon_queries / venue_rows / view_only / venue_only[v]`、`core_dropcopy_applied / seen / deferred`、`core_recon_leaves_breaks`、`core_recon_taken_back`、`core_recon_unseen_qty`、`core_late_fills`、`gw_reread_replaces[v]`、`sim_dropcopy_published / overflow[v]`。
- **限制**：
  - 重新納管時已漏計的成交，只有在 drop copy 或閘道之後送來該筆成交（`exec_id` 不為 0）、且 core 還保有該單紀錄時才會補回。drop copy ring 已滿而丟棄，或紀錄已被回收（單子結案後，空位用完時從最舊的開始回收）就補不回來，要靠 `core_recon_unseen_qty` 與日誌人工核對。
  - Open Orders 查詢是 exchange-sim 的帶外查詢 API（SHM 管道），不是 FIX `OrderMassStatusRequest (35=AF)` 或 OUCH 的會話內訊息。
  - Drop copy 是 SHM ring，不是獨立的 FIX drop-copy session；ring 滿時丟棄該筆並計數，閘道路徑與對帳仍會帶到該成交。
  - FIX venue 的視圖外殘單撤單依賴 FIX adapter 能否以未知 `ClOrdID` 送出撤單。

### 撤單被回「沒有這張單」 {#refused-cancel}

交易所以 `UNKNOWN_ORDER` 拒絕撤單，而 core 仍認為單子在場，有兩種可能，單看這則回報分不出來：

- 單子剛成交或結束，回報還在路上。這是撤單與成交交錯的正常情況。
- 新單從來沒有到達交易所。

處理方式：

1. 撤單維持未回覆，等 `--refused-cancel-wait-ms`（預設 200 ms，0 = 關閉）。這段時間內收到成交或撤單回報就照常結束，不需要對帳。
2. 沒有等到，才把單子標為 `UNKNOWN` 並要求該交易所對帳。不在交易所就以 ghost 結案；仍在場就補送一次撤單。
3. 同一張單只處理一次。第二次再被同樣拒絕，單子恢復在場並通知策略，不會一直對帳。

- 等待與 `UNKNOWN` 期間，保留的曝險都不釋放。結案後才到的成交仍計入部位。
- 同一個交易所因此而起的對帳，距離上一次對帳至少 1 秒，這段時間內的單子共用下一次。
- 等待期間連線斷線時，重新登入後的那一次對帳就會一併處理：core 先檢查斷線、再檢查逾時，所以不會連續對帳兩次。單子仍在交易所時，同一次對帳就補送撤單。
- 曾因此結案、之後又在交易所清單中出現而重新納管的單，視為第一次處理，不會因為再被拒絕就放著不管。
- 對帳期間，該交易所的閘道暫停送出新單、改單與撤單，收到清單後依序送出；另一個交易所不受影響。暫停的時間計入 `gw_recon_hold_ns[v]`（累計）與 `gw_recon_hold_max_ns[v]`（最長）。
- 目前兩個模擬交易所對「已成交」與「從來沒有」回的代碼相同（OUCH `UNKNOWN_ORDER`、FIX `CxlRejReason = 1`）。標準 FIX 對已結束的單可能回 0（太晚），兩者都對應到 `UNKNOWN_ORDER`，處理方式相同。
- 次數計入 `core_doubted_cancels`。ack 逾時關閉時（回測管線），維持原本的行為：單子恢復在場。

### 交易所拒絕代碼對照 {#reject-codes}

交易所的拒絕代碼和內部的 `RejectReason` 是兩套編號，由 `venue_adapters.hpp` 的對照表轉換。`KILL_SWITCH`、`TRADING_LOCKED`、`STRATEGY_FAULTED`、`FENCED` 等只有本系統會產生，core 與策略宿主會據此動作（例如清空排隊的委託），所以不接受交易所送來這些值。

| 內部原因 | FIX `OrdRejReason` (103) | FIX `CxlRejReason` (102) | OUCH |
| :--- | :--- | :--- | :--- |
| `RISK_LIMIT` | 3 | — | 同名代碼 |
| `UNKNOWN_ORDER` | 5 | 0（太晚）、1（沒有這張單） | 同名代碼 |
| `DUPLICATE_ORDER` | 6 | 6 | 同名代碼 |
| `INVALID_QTY` | 13 | — | 同名代碼 |
| `INVALID_PRICE`、`SELF_TRADE`、`THROTTLED` | — | — | 同名代碼 |
| `NO_ROUTE`（被拒，原因不明） | 其他值、未知值、欄位缺漏或格式錯誤 | 同左 | 其他值 |

- `OrdRejReason = 7`（與口頭委託重複）拒絕的是這張單本身，所以是 `NO_ROUTE`，不是 `DUPLICATE_ORDER`；後者代表另一張同編號的單仍然有效。
- 模擬的 FIX 交易所依同一張表送出標準代碼；沒有對應代碼的原因（例如價格不合）送 99。

### Hot Standby HA 與 Fencing（SUP-04，組 C 決議 5）
節點內建一台熱備 core（slot 10，`kSlotCoreStandby`），與主 core 共用同一個 `NodeControl::ha`（`ha::HaControlBlock`）。

- **角色與 epoch**：
  - 開機時 slot 7 的 core 以 CAS 取得 fencing epoch 1，成為主 core。之後啟動的任何 core（standby slot，或崩潰後重啟的 slot 7）都是熱備。
  - 主 core 每次 `heartbeat()` 都刷新 `ha.primary_hb_ns`。熱備發現心跳超過 **500 ms** 未更新時，以 CAS 取下一個 epoch（`HaNode::maybe_take_over`）；同時有多台熱備時只有一台會成功。熱備只會接管自己**已連續觀察滿一個逾時（500 ms）未改變**的 epoch：若另一台熱備剛完成 CAS、但新主的第一次心跳尚未寫入，第二台熱備看到的仍是舊主過期的心跳；有了此規則，epoch 一變就重新計時，新主一定有一整個逾時可以開始送心跳，不會被第二台熱備再 fencing（組 C 決策 8 回歸於 TSan 下抓到此競態，`test_ha_failover` 有對應單元測試）。
  - 主 core 送出的每筆委託，`header.seq` 都是 `make_fenced_seq(epoch, local_seq)`；`cmd_id` 也帶 epoch。WAL 的 `CORE_START` 記錄該實例的 epoch（capture 版本 2 起），重播時逐段套回。
- **熱備如何保持同步**：
  1. **Snapshot**：先載入最新的 core 狀態快照（`capture-<epoch>/snapshot/core-<wal_seq>.snap`，標頭含 capture id、WAL 序號、FNV 與狀態 CRC），只接受 `wal_seq ≤ journal_durable` 的快照。毀損的快照會被略過，改用前一份。
  2. **磁碟 WAL**：從快照位置套用已持久化的 WAL 到 `journal_durable`。
  3. **journald 複寫**：之後追 journald 的複寫 ring。每個 core slot 一條（`rpl0`/`rpl1`），journald 在 group commit、公布 `journal_durable` 之後，把剛持久化的 frame 推給**非主 core** 的 slot，不會阻塞。ring 滿時丟棄並計數；熱備發現序號跳號時，從磁碟補讀該區段（最多每 20 ms 一次）。
  4. **定期快照**：熱備每 `--snapshot-every N` 筆（預設 200,000）寫一份快照：先寫暫存檔，`fsync` 後 `rename`，再 `fsync` 目錄，只保留最新 2 份。對帳進行中不寫快照。
- **接手順序（fencing）**：
  1. 熱備取得新 epoch 後，記下舊主 pid，送出 `SIGKILL`（同主機 STONITH，`SIGSTOP` 卡死的舊主也會被殺）。
  2. 等 supervisor 回收舊主並 fence core 的輸出 ring（`orq`/`fl`/`jtp` 的 `producer_epoch` 遞增、`TRADING=LOCKED`、寫入 `ha_fenced_pid`）後，才 bind ring。
  3. 補上 `jtp` 中尚未持久化的尾端（`restore(..., from_seq)`），把所有未終結的單轉為 `UNKNOWN`，寫入帶新 epoch 的 `CORE_START`。
  4. 等兩個 `ord-gw` 都公布 `gw_fenced_epoch[v] ≥` 新 epoch，再走 Stage 4 對帳，然後由 supervisor 重新上膛。
- **接手後補送撤單**：舊主已決定的撤單可能還沒寫進 WAL、還在委託 ring（會被 `FencingGate` 拒絕），或因改單在途而延後（只記在 `cancel_after_change`）。新主因此這樣處理：
  - 還原時重新套用每一筆「會決定撤單」的輸入，但不送出：策略的 `CANCEL`、`STRATEGY_FAULTED`（含同一程序的所有策略群組成員）、`CANCEL_ALL`、讓連續拒單熔斷觸發的 `REJECTED`、讓虧損上限觸發的 `MARKET_READ`（門檻與 kill flag 也一併還原）。
  - `mark_all_unknown()` 把這些單標為 `cancel_owed`；對帳確認單子仍在交易所時補送一次撤單。改單在途的單則在改單有結果時撤掉存活的那張。
  - 重送撤單是安全的：交易所若已撤掉，只會回 `CANCEL_REJECTED`。`NEW` / `REPLACE` 仍然絕不重送。
  - 對帳還原的改單，還原時由對應的 `STRATEGY_OUTPUT`（改單被拒、原因 `NO_ROUTE`）得知並再還原一次，因此預扣曝險與舊主一致。
  - 不需要新的 WAL 紀錄種類。`MARKET_READ` 帶有當時計價用的中價（`mark`，0 = 該筆行情過期或沒有雙邊報價，未計價），還原時以同一個價格重新計算損益，所以虧損上限在同一筆行情觸發，已觸發的急停在 core 重啟、熱備接管與離線重播後都還在。
- **停用策略就會撤掉它的掛單** {#strategy-stop}：不論原因，行為一致：

  | 停用的原因 | 範圍 | 如何恢復 |
  | :--- | :--- | :--- |
  | 程序當掉或卡死 | 該程序的所有成員 | supervisor 重啟程序、舊委託清完後自動恢復 |
  | 虧損上限、連續拒單熔斷 | 該策略 | `ctl <tag> arm --strategy N` |
  | `ctl <tag> kill --strategy N` | 該策略 | `ctl <tag> restore --strategy N` |
  | 群組看門狗停用成員（回呼太久） | 該成員 | 重啟程序；撤單由宿主送出，每秒重試一次 |

  在場、尚未回應、改單中（撤改單後存活的那張）與 `UNKNOWN` 的單都會撤。撤單被交易所拒絕時每秒再送一次；斷線期間單子為 `UNKNOWN`，重連對帳後若仍在場就再撤，直到歸零。檢查跟著 ack 逾時掃描（每 100 ms），策略沉默時由時鐘紀錄推進，所以重播與熱備的結果相同。`ctl status` 顯示被停用的策略與剩餘掛單數，supervisor 日誌在停用、清完與 5 秒仍未清完時各記一次。
- **策略急停只有操作員能解除** {#strategy-kill}：虧損上限（`--max-loss-ticks`）或連續拒單熔斷觸發後，該策略不能再下新單或改單，撤單照常。只有 `llts_node ctl <tag> arm --strategy N` 能解除。supervisor 在程序重啟後自動送的策略 ARM 只結束 `STRATEGY_FAULTED`，不會解除急停；解除過的急停在重啟後也不會再出現。
  - 解除時持倉與損益不歸零。若虧損仍超過上限，下一筆雙邊行情會立即再次觸發，需先處理部位或以較高的上限重新啟動節點。
  - 整個節點冷啟動會建立新的 capture，不帶入前一次的部位與急停。
- **閘道端 fencing**：`ord-gw` 在每筆 `ORDER_INTENT` 送上線前用 `ha::FencingGate` 檢查 `fence_epoch_of(header.seq)`。舊 epoch 的 NEW 回 `REJECTED`，CANCEL/REPLACE 回 `CANCEL_REJECTED`，計入 `gw_stale_epoch_rejects[v]`。`ord-gw` 先讀取目前 epoch、再確認 `orq` 已清空，才公布 `gw_fenced_epoch[v]`。
- **舊主自我隔離**：主 core 每圈都檢查 `HaNode::still_primary()`。epoch 已被取走時立即退出，不再寫任何 ring。
- **崩潰處理**：supervisor 只把「已綁定的主 core」（`ha_primary_pid`）或「尚未綁定的 epoch 持有者」的死亡當成主 core 崩潰並 fence ring。熱備崩潰只會重啟，交易不受影響；重啟後的熱備會從快照開始。
- **觀測**：`ha.fencing_epoch`、`ha_primary_slot / ha_primary_pid / ha_fenced_pid`、`ha_takeovers`、`ha_last_takeover_gap_ns`（最後一次主心跳到新主綁定的時間）、`ha_last_catchup_records`、`ha_standby_applied / ha_standby_warm / ha_standby_disk_catchups`（`ha_standby_warm` = 1 表示現在有一台狀態完整的熱備；接手或熱備崩潰後是 0，直到下一台熱備就緒）、`ha_repl_published / ha_repl_dropped`、`snapshots_written / snapshot_last_seq / snapshot_loaded_seq`、`gw_fenced_epoch[v] / gw_stale_epoch_rejects[v]`。core 的統計固定發布在 slot 7 的頁面，與哪一台是主 core 無關。
- **測試**：
  - `test_group_c_core`：快照 + 後續紀錄 = 完整歷史（狀態位元組相同），以及快照檔的輪替與毀損回退。
  - `test_node_safety`：`NodeHotStandbyTakesOverWithANewFencingEpoch` 驗證熱備崩潰不影響交易且重啟後從快照開始，以及兩次主 core `SIGKILL` 的接手（epoch 1→2→3）與重播一致。`NodeStandbyFencesAndKillsAStalledPrimary` 驗證 `SIGSTOP` 卡死的主 core 在 2 s 看門狗之前就被熱備 STONITH。
- **限制**：
  - 主備在同一台主機、共用 SHM。STONITH 是同主機的 `SIGKILL`，不是跨機 fencing（例如 IPMI 或交換器埠）。
  - 複寫是 SHM ring，不是跨機網路複寫。
  - 接手時間約等於 500 ms 心跳逾時，再加上對帳時間。
  - 快照只用在同一個 capture 內（熱備重啟）；supervisor 冷啟動仍建立新的 capture，不承接前一次 boot 的狀態。

---

## 模組 11：全路徑觀測與遙測（ARC-07，組 C 決策 7）

- **目標藍圖**：6 點 `TraceSpan`（T0–T5）搭配各程序獨立 Probe Ring（drop-on-full）與 Prometheus 匯出。
- **目前實作**：`md-gw` 與 `ord-gw` 在進程內以 `LatencyHistogram`（HDR）量測 open-loop 行情延遲與跨程序 T2T（`md-gw rx → ord-gw tx`）並寫回 `NodeControl`；`llts-telemetryd` 每 200 ms 讀取這些延遲統計（行情 count/P50/P99/P99.9/max、兩個 venue 的 T2T P50/P99/P99.9）與速率，以 seqlock 發布 `tel_*` 遙測快照供 `llts_node ctl <tag> stats` 讀取，並寫入 `telemetry.log`。
- **延後至 Linux 階段**：Prometheus 匯出、獨立 Probe Ring、T0–T5 `TraceSpan` 與控制面 RBAC。

---

## 模組 12：商品主檔（Instrument Master）與交易日曆（ARC-09）

- **目前實作狀態**：**未實作（單商品 MVP）**。目前僅以設定欄位提供 `tick_size` 與單一商品常數 `kInstrument = 1`；完整不可變商品主檔與盤別交易日曆列為後續多商品擴充項目。

---

## 下一步閱讀

軟體核心的 12 大模組已具備完整工業級韌性；當我們希望將關鍵微結構反射延遲進一步從微秒壓縮至**百奈秒級**時，下一章將展開：[軟硬體整合 HAL 與 Verilator RTL 規格](/specs/hw-sw-codesign)。
