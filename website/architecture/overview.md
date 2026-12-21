# 系統總體架構與四執行平面

低延遲交易系統（Low-Latency Trading System, LLTS）的本質並非「把所有程式碼都寫成晦澀的組語」，而是透過**嚴格的執行平面邊界（Execution Plane Isolation）**、**單一寫入者資料流（Single-Writer Dataflow）** 與 **確定性事件溯源（Deterministic Event Sourcing）**，將極少數對奈秒/微秒敏感的關鍵路徑與高複雜度的帳務、落盤、監控與維運邏輯徹底解耦。

本章定義 LLTS 的總體拓撲、四執行平面延遲預算、五大不可妥協的架構鐵律、`ChannelConcept` 與兩種部署模式的現況與規劃，以及本藍圖融合三方獨立規劃的核心精華。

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

    FEED -.->|"md-gw 原始行情記錄 (獨立)"| JRN
    EXEC -.->|"core 單一寫入者 WAL<br/>(有界 ring, 滿載降級 CANCEL_ONLY)"| JRN
    EXEC -.->|"SHM NodeControl 計數器 (現況)"| TEL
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
| **Plane 1**<br>**SW Hot Path**<br>*(軟體快路徑)* | **300 ns – 2 µs**<br>*(單程序管線 / `--spin`；macOS 預設 idle-sleep P50 約 44 µs)* | 目標為 Linux 孤立核心（`isolcpus` / `nohz_full`）Spin-Poll；macOS 無法綁核且核心數有限，故多程序節點預設空轉 256 次後 `usleep(20)`，開啟 `--spin` 才切為純忙等 | 預分配 Slab 存取、無鎖 SPSC/SPMC 讀寫、位元運算、定點整數運算、靜態派發、寫入 Probe Timestamp | `malloc`/`new`/`free`、熱迴圈內阻塞式 `syscall`、Mutex / CondVar、C++ Exception Throw、`std::string` 格式化、磁碟 I/O | `FeedHandler`、`OrderBook`、`StrategyContainer`、`InlinePreTradeRisk`、`OMS`、`SOR`、`OrderGw` |
| **Plane 2**<br>**Warm Path**<br>*(溫路徑)* | **10 µs – 5 ms**<br>*(允許短暫排隊，絕不反壓 Plane 1)* | 一般 OS 排程執行緒／獨立工作程序，允許非阻塞或背景系統呼叫 | `mmap` 順序寫入 Journal、非同步 `msync`/`fdatasync`、TCP 補包、Drop Copy 三方對帳、HDR Histogram 彙整、盤中 PnL/OTR 計算 | 持有會阻塞 Plane 1 的鎖、覆寫或原地竄改 Hot Path 擁有之狀態 | `llts-journald`、`llts-telemetryd`、Gap Recovery、Reconciler、Standby Replicator |
| **Plane 3**<br>**Control & Cold Path**<br>*(控制與離線面)* | **1 ms – 數秒**<br>*(人工操作、批次編譯與離線分析)* | 標準 API 服務、CLI、Python 分析腳本、背景離線重播引擎 | 認證授權（RBAC）、稽核日誌寫入、策略參數驗證與 RCU 快照建構、HAL 規則靜態風控編譯、SQLite/DuckDB/ClickHouse 分析、微結構回測 | 直接讀寫 Hot Path 內部變數（必須經由 Command Ring 或 RCU 指標於事件邊界生效） | `llts-ctrl`、Rule Compiler、OOB Kill Switch、Deterministic Replay Runner、Backtester |

::: warning 延遲預算的黃金法則：關注尾延遲（P99 / P99.9 / Max），而非平均值
在低延遲交易中，99% 的時間都跑 500 ns 卻在市場劇烈波動（冷快取突發或 Page Fault / Timer Interrupt）時出現一筆 800 µs 的毛刺（Jitter），其交易損益表現往往劣於穩定 1.5 µs 且 P99.9 < 3 µs 的系統。四平面隔離的頭號價值正是**消除來自 I/O、GC/配置器、鎖競爭與維運指令的尾延遲毛刺**。
:::

---

## 二、五大不可動搖的架構鐵律

三份獨立設計在底層公理上高度收斂，這五條鐵律是後續所有程式碼審查（Code Review）與自動化不變量測試的最高判準：

### 鐵律 1：快慢嚴格分離與零反壓（Zero Backpressure on Hot Path）
- SW Hot Path 啟動後即完成記憶體預分配，並於進入 `armed` 狀態後開啟 `AllocationGuard`（`abort_on_violation = true`），確保**全域 `operator new` 計數嚴格為 0**（已同時落實於單程序 `TradingPipeline` 與多程序 `llts_node` 的 `md-gw`、`strategy`、`core`、`ord-gw`，包含線上對帳、快照補包與分段切換路徑）。`mlockall` 於非 Sanitizer 建置下採 best-effort 呼叫（無特權 macOS 環境會回傳 `EPERM`，鎖頁為 Linux 目標環境保證）。
- 遙測探針與非同步日誌若因下游消費不及造成 Ring 滿溢，策略是**明確計數丟棄（drop counter 遞增並上報異常）或觸發告警**。
- **Journal 是例外：它不能丟，因此不是「零反壓」，而是「有界反壓 + 明確降級」**（現況，見[核心 WAL 反壓與混合 Journaling](/specs/journal-backpressure)）：core 對 WAL ring 只嘗試一次、絕不自旋；lag 達 50 % 告警、75 % 或 journald 停止時鎖為 `CANCEL_ONLY`（新單停止、撤單與回報照常）；ring 真的滿了就寫入可驗證的 `GAP` 標記並鎖存 fault，而不是覆寫或靜默丟棄。

### 鐵律 2：單一寫入者原則（Single-Writer Principle）
- 每一個核心可變狀態——包含特定標的的 `OrderBook`、特定帳戶風控域的 `Position & RiskLedger`、特定交易所連線的 `SessionSeqNum`——在系統中**永遠只有唯一一個寫入執行緒／程序**。
- 寫入者完全不需要 Mutex 或複雜的 CAS 迴圈即可更新本地狀態；跨核心資料傳遞全面採 `alignas(128)`（兼顧 x86 64B 與 Apple Silicon 128B cache line 避免 False Sharing）的無鎖 SPSC / SPMC Ring，傳遞不可變（Immutable）POD 事件。

### 鐵律 3：事件溯源與 Bit-identical 確定性
- 單程序管線（`TradingPipeline`）將時鐘（`ClockConcept`）、網路封包收發（`TransportConcept`）與事件流錄入定序日誌，**單程序 Live、Replay 與 Backtest 共用同一份 `TradingPipeline` 程式碼**，相同輸入重跑 N 次產生的 `OrderIntent` 與帳本 SHA-256 **100% Bit-identical**。
- **多程序節點現況**：core 的 WAL 記錄它實際消費的輸入（含時間、來源 ring、venue 健康、行情失效旗標、准入決策、讀到的行情發布序號與 CRC），md-gw 另外記錄原始 A/B 行情；`llts_node replay` 共用 `capture::Decisions` 與 `capture::Market` 重建並逐筆比對（策略、ord-gw、交易所不重播，詳見[核心 WAL 反壓與混合 Journaling](/specs/journal-backpressure#replay)）。多程序節點與單程序 `TradingPipeline` 已共用同一個 `core::TradingCore`（組 C 決議 1，見[第三節](#channel-concept)）。
- 所有價格採 `int64_t` 定點 ticks（例如 1 tick = 10⁻⁴），禁用浮點數以杜絕跨平台或最佳化層級造成的捨入飄移。

### 鐵律 4：同步風控與交易安全不變量優先
- Tier 1 Pre-trade 風控必須位於送單前的**同步路徑（Inline）**，且以最壞情況（Worst-Case In-Flight Exposure）計算曝險：
  - 最大多頭曝險：`Position + PendingBuyQty + HwReservedBuyQty <= MaxLong`
  - 最大空頭曝險：`Position - PendingSellQty - HwReservedSellQty >= -MaxShort`（`MaxShort` 一律為正數大小，見 R2-6）
- **禁止樂觀釋放額度**：送出 `CancelRequest` 進入 `PendingCancel` 期間，交易所仍可能成交（撤單競態）；在收到確定的 `Canceled` / `Rejected` / `Filled` 終態前，絕不可提前扣減 `PendingQty`。
- **多層獨立 Kill Switch**：至少具備策略級、帳戶/核心級、閘道出口級、硬體 BAR0 閘門與交易所 Cancel-on-Disconnect（COD）多層獨立熔斷，任一層軟體死鎖都仍能由外層獨立截斷。

### 鐵律 5：軟硬體「大腦皮質 / 脊髓反射弧」協同
- 軟體（大腦皮質）負責完整的行情建模、策略研究、風險帳務與規則編譯；硬體（脊髓反射弧）只執行軟體預先編譯、預先通過靜態風控審查的固定規則（`HalTriggerRule`）與預組封包樣板（`HalOrderTemplate`）。
- 絕不允許 CPU 與 FPGA 共享一份透過非同步更新的額度各自放行下單。必配**額度硬分割與預扣**、**`one_shot = 1` 觸發自鎖**、**5ms 軟體心跳硬體看門狗**與 **DMA Audit Ring 強制回報 OMS**。

---

## 三、單一交易核心、`ChannelConcept` 與兩種部署拓撲 {#channel-concept}

**組 C 決議 1（ARC-01 / ARC-02）已落地：回測與實盤共用同一個交易核心。** 單程序 `core::TradingPipeline` 不再自帶 `OrderStateMachine` 與事件迴圈，而是**由節點本身的各階段組成**：

```
feed（解碼 + L3 簿）→ StrategyHost / GroupHost → core::TradingCore（風控、STP、OMS 帳本、SOR）→ OuchVenueAdapter 出口
```

兩種拓撲的差別只剩**階段之間的通道**：

```cpp
// include/llts/core/trading_pipeline.hpp — 階段之間的通道契約
template <typename Ch, typename T>
concept ChannelConcept = requires(Ch& ch, const T& v) {
    { ch.push(v) } -> std::same_as<bool>;
};
```

- **單程序（`TradingPipeline`）**：通道是 `FifoChannel<T, Cap>`，每個事件後以 `pump()` run-to-completion 排空，確定性、零鎖。
- **多程序（`llts_node`）**：通道是 SHM ring（`ShmSpscRing` / `ShmSpmcRing`，含 peek/consume、overrun、`producer_epoch` fence 等崩潰語意，這些仍留在 ring 層，不進 concept）。
- 兩邊跑的是**同一個** `core::TradingCore`（`MultiStrategyCore` + Tier 1 `InlinePreTradeRisk` + 跨策略 STP + SOR）與**同一個** `StrategyHost` / `GroupHost`；差別只在 `TradingCoreConfig` 的容量 traits（`NodeCoreTraits` / `PipelineCoreTraits`）。
- 結果：`node_vs_backtest` 對所有內建策略（含使用原生 REPLACE 的 `join_touch_mm` 與 MARKET 單）**逐位元相同**；回歸、Phase 6、重播與 microopt 黃金雜湊**全數不變**（見[Phase 6 報告的黃金雜湊表](/roadmap/phase-6#group-c-golden)）。

### 由統一帶來的語意變化

| 項目 | 統一前（獨立 `OrderStateMachine`） | 統一後（同一個 `TradingCore`） |
| :--- | :--- | :--- |
| core 拒單（風控、STP、kill、未上膛） | 在 `submit` 內同步回傳 `on_decision_rejected` | 經通道**非同步**以 `OuchRejected` 回報策略（與節點一致）；只有宿主本地拒絕（`THROTTLED`、`UNKNOWN_ORDER`、`INVALID_QTY`）仍同步回呼 |
| MARKET 單 | 管線內部特例 | 轉為帶 `market_protection_ticks` 保護價的 IOC 限價單（與節點一致） |
| REPLACE | 單程序原生、節點以撤單 + 新單模擬 | 兩邊皆為**原生** REPLACE（決議 2） |
| 改單預扣 | — | 預設非原子：最壞情況同時預扣「舊單剩餘 + 新單剩餘」；`PipelineConfig::atomic_replace` 可改為只預扣差額（RSK-10） |
| 出口送單失敗 | — | 只要嘗試送出即視為已送（傳輸回傳 false 屬投遞不明，保留預扣等待回報）；只有 `can_send()` 為 false 才拒絕：core 結案 NEW 幽靈單或還原 REPLACE，宿主收到 `TRADING_LOCKED` |
| `HotPathTuning::kOmsKeySoA` | 切換 OMS 索引佈局 | **已無作用**（帳本佈局由 core 決定）；`kBranchlessRisk` 仍傳入 core |

### 兩種部署拓撲對比

```mermaid
flowchart LR
    subgraph RTC["模式 A：單程序 (TradingPipeline)"]
        direction LR
        A1["Feed + L3 Book"] -->|"FifoChannel"| A2["StrategyHost / GroupHost"]
        A2 -->|"FifoChannel"| A3["TradingCore"]
        A3 -->|"FifoChannel"| A4["OuchVenueAdapter"]
    end

    subgraph SHM["模式 B：多程序 SHM 匯流排 (llts_node)"]
        direction LR
        B1["llts-md-gw"] -->|"SHM SPMC Ring"| B2["llts-strategy ×2<br/>(StrategyHost / GroupHost)"]
        B2 -->|"SHM SPSC Ring"| B3["llts-core<br/>(TradingCore)"]
        B3 -->|"SHM SPSC Ring"| B4["llts-ord-gw ×2 (OUCH/FIX)"]
    end
```

| 比較維度 | 模式 A：單程序（`core::TradingPipeline`） | 模式 B：SHM 多程序（`apps/llts_node.cpp`） |
| :--- | :--- | :--- |
| **適用場景** | 確定性回測、重播、微優化、S01–S15 混沌驗證 | 多策略隔離、多場 OUCH+FIX、崩潰自癒與 S16–S21、S04N/S05N/S10N/S14N 混沌驗證 |
| **階段通道** | `FifoChannel`，`pump()` run-to-completion | SHM ring；每跳一次跨核快取行轉移 + acquire/release（`--spin` 約 40–80 ns；macOS 預設 idle-sleep 約數十 µs） |
| **故障隔離** | 單一程序 | 單策略崩潰不影響 core / ord-gw，core 自動批撤殘單；策略以 `PROT_READ` 映射 `NodeControl` |
| **交易核心** | `core::TradingCore<PipelineCoreTraits>` | `core::TradingCore<NodeCoreTraits>`（同一份程式碼） |
| **策略** | 任何 `StrategyConcept` 或 `StrategyGroup<S...>`，以樣板參數內聯 | 同一批型別經編譯期註冊表放上策略程序，見[節點策略程序](/architecture/node-strategies) |
| **確定性重播** | `DeterministicReplayRunner` / 回測器在程序內重跑 | `llts_node replay` 共用 `capture::Decisions` 與 `capture::Market` 比對 WAL |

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
