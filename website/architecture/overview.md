# 系統總體架構與四執行平面

低延遲交易系統（Low-Latency Trading System, LLTS）的本質並非「把所有程式碼都寫成晦澀的組語」，而是透過**嚴格的執行平面邊界（Execution Plane Isolation）**、**單一寫入者資料流（Single-Writer Dataflow）** 與 **確定性事件溯源（Deterministic Event Sourcing）**，將極少數對奈秒/微秒敏感的關鍵路徑與高複雜度的帳務、落盤、監控與維運邏輯徹底解耦。

本章定義 LLTS 的總體拓撲、四執行平面延遲預算、五大不可妥協的架構鐵律、`ChannelConcept` 雙部署模式，以及本藍圖融合三方獨立規劃的核心精華。

---

## 一、四執行平面職責邊界與延遲預算

LLTS 將所有執行元件依延遲敏感度與副作用類型，嚴格劃分為四個平面。任何跨平面通訊都必須通過明確定義的非阻塞資料結構（MMIO / DMA Ring / SPSC-SPMC Ring / RCU Double-Buffer），**嚴禁下游慢平面反壓上游快平面**。

```mermaid
flowchart TB
    EX["交易所撮合引擎 / Exchange Simulator<br/>(ITCH / SBE Multicast A/B + OUCH / FIX TCP)"]

    subgraph HW["Plane 0: HW Fast Path — 硬體快路徑 (數十 ~ 數百 ns)"]
        direction LR
        RX["RX MAC + PTP HW TS"] --> PARSE["Cut-Through Parser &<br/>Pre-armed Trigger CAM<br/>(One-Shot + Double-Bank)"]
        PARSE --> HWRISK["HW Inline Risk Gate<br/>(Quota + Kill + Watchdog)"]
        HWRISK --> TXP["TX Template Patcher"]
    end

    subgraph HOT["Plane 1: SW Hot Path — 軟體快路徑 (百 ns ~ 數 µs)"]
        direction LR
        FEED["Feed Handler<br/>A/B 仲裁 + Zero-Copy 解碼"]
        BOOK["L2 / L3 OrderBook<br/>(O(1) Ladder + Bitmap + Pool)"]
        STRAT["Multi-Strategy Container<br/>(Concepts 靜態派發 + 子帳本)"]
        EXEC["Execution Shard<br/>Inline Risk + STP + OMS + SOR"]
        FEED -->|"SPMC Sequenced Ring"| BOOK --> STRAT -->|"SPSC Intent Ring"| EXEC
    end

    subgraph WARM["Plane 2: Warm Path — 溫路徑 (10 µs ~ 數 ms)"]
        direction LR
        JRN["mmap Event Journal<br/>+ Snapshot + Standby 複寫"]
        REC["Gap 補包 & 三方對帳<br/>(Local / Venue / DropCopy)"]
        TEL["T0–T5 HDR Telemetry<br/>+ 盤中 PnL / OTR 監控"]
    end

    subgraph CTRL["Plane 3: Control & Cold Path — 控制與離線面 (ms ~ 秒級)"]
        direction LR
        CP["Control Server (gRPC / CLI)<br/>權限 / 稽核 / RCU 參數 / Rule Compiler"]
        KILL["獨立 OOB Kill Switch & Watchdog"]
        BT["Deterministic Replay &<br/>Queue-Position Backtester"]
    end

    EX -->|"Multicast A/B"| RX
    TXP -->|"HW Fast Order"| EX
    RX -->|"Kernel Bypass / Socket"| FEED
    PARSE -.->|"HW Audit DMA Ring"| EXEC
    EXEC -->|"Order Entry (OUCH / FIX)"| EX
    EX -->|"Execution Reports"| EXEC

    FEED -.->|"Ring Tap (Zero Backpressure)"| JRN
    EXEC -.->|"Ring Tap (Zero Backpressure)"| JRN
    EXEC -.->|"Probe Ring"| TEL
    JRN --> REC
    JRN --> BT

    CP -->|"Command Ring / RCU Ptr"| HOT
    CP -->|"MMIO Stage / Commit"| PARSE
    KILL -->|"最後出口閘門"| EXEC
    KILL -->|"BAR0 Kill Gate"| HWRISK
```

### 四執行平面規格與延遲預算表

| 執行平面 | 目標延遲預算 | 執行模型與硬體資源 | 允許動作 | 嚴格禁止事項 | 核心元件 |
| :--- | :--- | :--- | :--- | :--- | :--- |
| **Plane 0**<br>**HW Fast Path**<br>*(硬體快路徑)* | **110 ns – 500 ns**<br>*(322.26 MHz 下 < 35–64 cycles)* | FPGA / Verilator SystemVerilog RTL 固定管線（AXI4-Stream Cut-Through） | 封包邊界解析、CAM 預武裝規則比對、硬體額度檢查、封包樣板填值送出、DMA Audit 回報 | 動態記憶體配置、複雜動態委託簿維護、跨策略狀態協調、自主無限次重送 | `axi_eth_rx_parser`、`hw_trigger_cam`、`hw_inline_risk_gate`、`tx_template_patcher` |
| **Plane 1**<br>**SW Hot Path**<br>*(軟體快路徑)* | **300 ns – 2 µs**<br>*(內部 Tick-to-Trade P50；直通模式 < 500 ns)* | 專用孤立核心（Linux `isolcpus` / `nohz_full`；macOS 效能核心鎖定）、Spin-Poll 事件迴圈 | 預分配 Slab 存取、無鎖 SPSC/SPMC 讀寫、位元運算、定點整數運算、靜態派發、寫入 Probe Timestamp | `malloc`/`new`/`free`、任何 `syscall`、Mutex / CondVar、C++ Exception Throw、`std::string` 格式化、磁碟 I/O | `FeedHandler`、`OrderBook`、`StrategyContainer`、`InlinePreTradeRisk`、`OMS`、`SOR`、`OrderGw` |
| **Plane 2**<br>**Warm Path**<br>*(溫路徑)* | **10 µs – 5 ms**<br>*(允許短暫排隊，絕不反壓 Plane 1)* | 一般 OS 排程執行緒／獨立工作程序，允許非阻塞或背景系統呼叫 | `mmap` 順序寫入 Journal、非同步 `msync`/`fdatasync`、TCP 補包、Drop Copy 三方對帳、HDR Histogram 彙整、盤中 PnL/OTR 計算 | 持有會阻塞 Plane 1 的鎖、覆寫或原地竄改 Hot Path 擁有之狀態 | `llts-journald`、`llts-telemetryd`、Gap Recovery、Reconciler、Standby Replicator |
| **Plane 3**<br>**Control & Cold Path**<br>*(控制與離線面)* | **1 ms – 數秒**<br>*(人工操作、批次編譯與離線分析)* | 標準 API 服務、CLI、Python 分析腳本、背景離線重播引擎 | 認證授權（RBAC）、稽核日誌寫入、策略參數驗證與 RCU 快照建構、HAL 規則靜態風控編譯、SQLite/DuckDB/ClickHouse 分析、微結構回測 | 直接讀寫 Hot Path 內部變數（必須經由 Command Ring 或 RCU 指標於事件邊界生效） | `llts-ctrl`、Rule Compiler、OOB Kill Switch、Deterministic Replay Runner、Backtester |

::: warning 延遲預算的黃金法則：關注尾延遲（P99 / P99.9 / Max），而非平均值
在低延遲交易中，99% 的時間都跑 500 ns 卻在市場劇烈波動（冷快取突發或 Page Fault / Timer Interrupt）時出現一筆 800 µs 的毛刺（Jitter），其交易損益表現往往劣於穩定 1.5 µs 且 P99.9 < 3 µs 的系統。四平面隔離的頭號價值正是**消除來自 I/O、GC/配置器、鎖競爭與維運指令的尾延遲毛刺**。
:::

---

## 二、五大不可動搖的架構鐵律

三份獨立設計在底層公理上高度收斂，這五條鐵律是後續所有程式碼審查（Code Review）與自動化不變量測試的最高判準：

### 鐵律 1：快慢嚴格分離與零反壓（Zero Backpressure on Hot Path）
- SW Hot Path 啟動後即執行記憶體預分配與頁表鎖定（`mlockall` / 預觸碰所有頁面），進入 `armed` 狀態後**全域 `operator new` 計數必須嚴格為 0**（測試與預發環境中直接以自訂 allocator hook 在 `armed` 後觸發 `abort()`）。
- 遙測探針與非同步日誌若因下游消費不及造成 Ring 滿溢，策略是**明確計數丟棄（drop counter 遞增並上報異常）或觸發告警**，唯有 **Journal** 在嚴格持久化模式或高危狀態下才會依政策決定是否進入降級保護（由風控閘門鎖單，而非讓 Hot Path 無限自旋卡死）。

### 鐵律 2：單一寫入者原則（Single-Writer Principle）
- 每一個核心可變狀態——包含特定標的的 `OrderBook`、特定帳戶風控域的 `Position & RiskLedger`、特定交易所連線的 `SessionSeqNum`——在系統中**永遠只有唯一一個寫入執行緒／程序**。
- 寫入者完全不需要 Mutex 或複雜的 CAS 迴圈即可更新本地狀態；跨核心資料傳遞全面採 `alignas(128)`（兼顧 x86 64B 與 Apple Silicon 128B cache line 避免 False Sharing）的無鎖 SPSC / SPMC Ring，傳遞不可變（Immutable）POD 事件。

### 鐵律 3：事件溯源與 Bit-identical 確定性
- 任何會導致非確定性的外部輸入——牆上時鐘（`ClockConcept`）、網路封包收發（`TransportConcept`）、控制面參數變更（`ControlAppliedEvent`）、硬體自主觸發結果（`HwAuditEvent`）——皆被抽象為顯式事件並錄入定序日誌（Sequenced Event Journal）。
- **Live、Replay 與 Backtest 共用同一份核心邏輯二進位碼**。給予完全相同的輸入事件流，任意重跑 N 次產生的 `OrderIntent` 與帳本狀態雜湊（SHA-256）必須 **100% Bit-identical**。
- 所有價格採 `int64_t` 定點 ticks（例如 1 tick = 10⁻⁴ 或商品主檔定義之最小跳動單位），禁用浮點數以杜絕跨平台/優化層級造成的捨入飄移。

### 鐵律 4：同步風控與交易安全不變量優先
- Tier 1 Pre-trade 風控必須位於送單前的**同步路徑（Inline）**，且以最壞情況（Worst-Case In-Flight Exposure）計算曝險：
  - 最大多頭曝險：`Position + PendingBuyQty + HwReservedBuyQty <= MaxLong`
  - 最大空頭曝險：`Position - PendingSellQty - HwReservedSellQty >= MaxShort`
- **禁止樂觀釋放額度**：送出 `CancelRequest` 進入 `PendingCancel` 期間，交易所仍可能成交（撤單競態）；在收到確定的 `Canceled` / `Rejected` / `Filled` 終態前，絕不可提前扣減 `PendingQty`。
- **多層獨立 Kill Switch**：至少具備策略級、帳戶/核心級、閘道出口級、硬體 BAR0 閘門與交易所 Cancel-on-Disconnect（COD）多層獨立熔斷，任一層軟體死鎖都仍能由外層獨立截斷。

### 鐵律 5：軟硬體「大腦皮質 / 脊髓反射弧」協同
- 軟體（大腦皮質）負責完整的行情建模、策略研究、風險帳務與規則編譯；硬體（脊髓反射弧）只執行軟體預先編譯、預先通過靜態風控審查的固定規則（`HalTriggerRule`）與預組封包樣板（`HalOrderTemplate`）。
- 絕不允許 CPU 與 FPGA 共享一份透過非同步更新的額度各自放行下單。必配**額度硬分割與預扣**、**`one_shot = 1` 觸發自鎖**、**5ms 軟體心跳硬體看門狗**與 **DMA Audit Ring 強制回報 OMS**。

---

## 三、`ChannelConcept` 雙部署拓撲設計

LLTS 在架構上不將「單程序低延遲」與「多程序崩潰隔離」視為互斥選項，而是透過 C++20 `Concept` 抽象出統一的通訊介面 `ChannelConcept`，讓相同的策略與核心邏輯能在**編譯期零額外開銷**下切換兩種拓撲：

```cpp
namespace llts::ipc {

template <typename Ch, typename T>
concept ProducerChannelConcept = requires(Ch& ch, const T& ev) {
    { ch.try_publish(ev) } noexcept -> std::same_as<bool>;
    { ch.capacity() } noexcept -> std::convertible_to<std::size_t>;
};

template <typename Ch, typename Fn>
concept ConsumerChannelConcept = requires(Ch& ch, Fn&& fn) {
    // 批次消費事件，回傳本次處理筆數；在直通模式下為零拷貝 inline 呼叫
    { ch.poll(std::forward<Fn>(fn), std::size_t{}) } noexcept -> std::convertible_to<std::size_t>;
};

} // namespace llts::ipc
```

### 兩種部署拓撲對比

```mermaid
flowchart LR
    subgraph RTC["模式 A：單線程直通拓撲 (Run-to-Completion / In-Process Direct)"]
        direction LR
        A1["Feed Decoder"] -->|"inline call / 0 ns"| A2["L3 OrderBook"]
        A2 -->|"inline call / 0 ns"| A3["Strategy"]
        A3 -->|"inline call / 0 ns"| A4["Inline Risk + OMS"]
        A4 -->|"inline call / 0 ns"| A5["Order Gateway"]
    end

    subgraph SHM["模式 B：多程序 SHM 匯流排拓撲 (Process-Isolated Production)"]
        direction LR
        B1["llts-md-gw"] -->|"SHM SPMC Ring<br/>(~40–80 ns)"| B2["llts-strategy ×N"]
        B2 -->|"SHM SPSC Ring<br/>(~40–80 ns)"| B3["llts-core<br/>(Risk + OMS + SOR)"]
        B3 -->|"SHM SPSC Ring<br/>(~40–80 ns)"| B4["llts-ord-gw ×K"]
    end
```

| 比較維度 | 模式 A：單線程直通（Direct / RTC） | 模式 B：SHM 多程序匯流排（Multi-Process SHM） |
| :--- | :--- | :--- |
| **適用階段與場景** | Phase 0–2 開發驗證、確定性回測、超極致單策略共置（Ultra-Low Latency Co-location） | Phase 3+ 生產拓撲、多策略混跑、多交易所閘道隔離、高可用與故障自癒 |
| **跨模組呼叫開銷** | **0 ns**（編譯期 inline 展開，同核 L1i/L1d 熱快取） | **~40–80 ns / hop**（跨核 L2/LLC 快取行轉移 + Acquire/Release 屏障） |
| **故障隔離能力** | 單一策略 SEGFAULT 會連帶拖垮整個核心與下單閘道 | 單策略崩潰完全不影響 `llts-core`、`llts-ord-gw` 與其他策略，且 `core` 立即自動批撤殘單 |
| **權限最小化** | 所有模組共用同一個 OS Process 權限 | 策略程序無網路 socket 權限、無直接對外送單權限；只有 `ord-gw` 持有交易所憑證與 TCP 連線 |
| **核心程式碼差異** | **0 行差異**（透過 CMake / Template policy 替換 `DirectChannel` 與 `ShmRingChannel`） | **0 行差異**（訊息格式完全一致，皆為 64B Block POD） |

::: tip 為什麼從 Phase 0 就要抽象 `ChannelConcept`？
如果前期直接把函式呼叫寫死，Phase 3 拆多程序時往往會演變成大規模重寫且破壞 Replay 確定性；反之若一開始就強行跑 8 個程序，會讓 Phase 0–1 的 gdb/lldb 除錯與單元驗證成本倍增。`ChannelConcept` 讓我們兼具兩者優勢：**邏輯零耦合、部署彈性切換**。
:::

---

## 四、三方架構規劃精華對照與融合

LLTS 整合架構並非單一觀點的妥協，而是精準吸收了三份獨立規劃的最強面向，將其融合成單一規格：

| 來源規劃者 | 核心設計哲學 | 納入 LLTS 統一規格的關鍵精華 | 對應規格章節 |
| :--- | :--- | :--- | :--- |
| **GPT-6.3-Astra** | 正確性不變量與統計量測紀律 | • **Day-1 黃金撤單競態歷程**（10 股買→成交 4→撤單→競態再成交 2→撤 4 + 重送 + 崩潰注入），貫穿 Phase 0 到 Failover 與 RTL<br>• **CPU / FPGA 額度硬分割防雙花協定**（如 60/40 分帳，調額必經凍結→排清→對帳→收回）<br>• **嚴謹量測尺規**：明確拆解 `Lapp` / `Lwire` / `RTT`、開迴路壓測、單變量優化晉級門檻（最差輪 P99.9 改善 ≥ 20% 或容量 +30%） | [軟硬體協同規格](/specs/hw-sw-codesign)<br>[實作路線與尺規](/roadmap/phases) |
| **Gemini Carbon** | 機械同情與程式碼／RTL 實戰藍圖 | • **完整 C++20 HAL 4 通道 Struct 記憶體佈局**與 `ChannelConcept` 雙拓撲切換<br>• **4 模組可綜合 SystemVerilog RTL 切分**（322.26 MHz 10GbE Cut-Through < 35 cycles ≈ 110 ns）<br>• **Sparse Burst 冷快取壓測 + `dry_run` Cache Warming**、Markout Curve / Adverse Selection 回測與完整工程結構 | [內部二進位協定](/specs/canonical-protocol)<br>[軟硬體協同規格](/specs/hw-sw-codesign) |
| **Claude Opus 5.5** | 全模組完整性與合規防線 | • **完整生產級模組切分**（涵蓋商品主檔、交易日曆、DROP COPY 三方對帳、Hot Standby Fencing）<br>• **6 層獨立 Kill Switch** 與 SEC 15c3-5 / MiFID II RTS 6 & 25 合規思維對照<br>• **4 後端漸進式 HAL 演進路徑**（`SwEmulatedHal` → `ShmDevice` → `VerilatorDevice` → `PcieDevice`）與系統化參考書單 | [多程序生命週期](/architecture/process-lifecycle)<br>[核心子系統規格](/specs/core-modules) |

---

## 下一步閱讀

了解四執行平面與架構鐵律後，下一章將深入生產拓撲的實際運作骨幹：[多程序拓撲、生命週期與崩潰隔離](/architecture/process-lifecycle)。
