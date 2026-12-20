# 低延遲交易系統框架（LLTS）— 三方架構規劃彙整與整合藍圖

> **歷史藍圖註記（SUP-05 / BLD-05）**：本文件為 Phase 0 開工前彙整之初始規劃藍圖，已被網站規格書（`website/`，線上版 <https://cyctw.github.io/llts/>）取代為現行唯一事實來源。特別注意：第 7.1 節的 6 階段啟動順序為早期草案，實際 `llts_node` 與現行規格（[多程序生命週期](../website/architecture/process-lifecycle.md)）以 **Stage 2 `core` 重播 → Stage 3 `md-gw`/`ord-gw` 啟動 → Stage 4 閘道視圖對帳 → Stage 5 `strategy` 與 `ARM_TRADING`** 順序為準；且 `TRADING` 狀態名稱為 `LOCKED` / `ARMED`（非 `LOCK_NEW_ORDERS`）。

本報告彙整三位獨立規劃者（**GPT-6.3-Astra**、**Gemini Carbon**、**Claude Opus 5.5**）針對「低延遲交易系統框架（Low-Latency Trading System Framework）」產出的完整規劃，提煉三方共識、各自獨到亮點，並整合成一套可直接開工的**統一推薦架構與 Phase 0–6 漸進式學習路線圖**。

---

## 一、三方規劃定位與核心差異總覽

三位規劃者在核心原則上高度一致，但在「工程切入點與深挖維度」上呈現極佳的互補：

| 比較維度 | GPT-6.3-Astra | Gemini Carbon | Claude Opus 5.5 |
| :--- | :--- | :--- | :--- |
| **核心風格** | **正確性不變量與統計紀律導向** | **機械同情與程式碼/RTL 實戰藍圖導向** | **百科全書式生產模組與合規視角** |
| **最具代表性亮點** | • **Day-1 黃金測試歷程**（10 股買→成交 4→撤單→競態再成交 2→撤 4 + 重送 + 任意崩潰，一路沿用到 Failover 與 RTL）<br>• **CPU/FPGA 額度切割防雙花**（如 60/40 分帳，調額必經凍結→排清→對帳→收回）<br>• **嚴謹量測尺規**：開迴路壓測、明確切分 `Lapp`/`Lwire`/`RTT`、Phase 5 優化晉級門檻（p99.9 改善 ≥20% 或容量 +30% 才納入） | • **完整 C++20 HAL 4 通道 Struct 藍圖**與 `ChannelConcept` 雙拓撲編譯切換（單線程直通 vs SHM 多程序）<br>• **4 模組可綜合 SystemVerilog RTL 切分**（322.26 MHz 10GbE Cut-Through < 35 cycles ≈ 110 ns）<br>• **Sparse Burst 冷快取壓測 + `dry_run` Cache Warming**、Markout Curve / Adverse Selection 回測指標與完整目錄樹藍圖 | • **21 大完整模組 (M1–M21)** 與 7 層分層 (L0–L6)，系統性補齊所有周邊設施<br>• **6 層獨立 Kill Switch** + SEC 15c3-5 / MiFID II RTS 6 & 25 合規對照<br>• **4 種 HAL 後端**（`SoftDevice` / `ShmDevice` / `VerilatorDevice` / `PcieDevice`）與系統學習書單/演講索引 |
| **建議主力語言** | C++20（或全套 Rust，不混養兩套核心） | C++20/23 + Python（`nanobind`/`pybind11`） | C++23 + Python + SystemVerilog |
| **拓撲演進策略** | Phase 0–2 單核事件迴圈 → 剖析瓶頸後同 NUMA 拆核/分片，慢策略移獨立程序 | 抽象 `EventChannel`，原生並存單線程直通（省 40–80ns）與 HugePages SHM 多程序匯流排 | Phase 1–2 單程序（但模組間即走 ring）→ Phase 3 拆為 `md_gw/core/ord_gw/journald/ctrl/monitor` |
| **持久化語意** | 明確對比「非同步追加（量化遺失窗）」與「嚴格 WAL（`fdatasync` 成功才放行送單）」 | 快路徑零 DB，採預分配 `mmap` 滾動分段 Journal，旁路寫 SQLite/DuckDB/ClickHouse | `mmap` append-only Journal + 週期 Snapshot；崩潰尾端遺失靠交易所三方對帳補齊 |
| **Kernel Bypass 路線** | 非阻塞 Socket → 剖析證實瓶頸再比對 AF_XDP 與 DPDK（TCP 先留核心棧） | POSIX Socket → Linux `AF_XDP` / `io_uring` → 預留 Solarflare `ef_vi`（二手 X2522） | Socket (`SO_BUSY_POLL`) → `AF_XDP` → DPDK / Solarflare `ef_vi` + Onload/TCPDirect |
| **硬體協作起點** | 先做板卡「旁聽模式」與參考模型零差異，再區分「僅出意圖」vs「硬體直送」 | HAL 四通道先行 + 軟體額度預扣 + One-Shot 自鎖 + 5ms 硬體看門狗 → Verilator RTL | Phase 2 先定 HAL + `SoftDevice`，Phase 6 進 `ShmDevice` → Verilator+cocotb → 選配 Alveo |
| **預估週期** | 7 階段 (P0–P6)，以不變量與門檻驅動晉級 | 7 階段 (Phase 0–6)，約 22–28 週 | 7 階段 (Phase 0–6)，兼職約 10–14 個月 |

---

## 二、三方高度共識的五大架構鐵律

三份獨立設計在底層原則上幾乎完全收斂，可作為本專案不可動搖的架構公理：

1. **四平面嚴格隔離**：
   - **HW Fast Path（數十~數百 ns）**：硬體線速解碼、預武裝規則觸發、硬體風控閘門與看門狗。
   - **SW Hot Path（百 ns ~ 數 µs）**：`isolcpus` 綁核輪詢、啟動期全預分配（Zero `malloc`/Page Fault）、零鎖、零 `syscall`、零例外、編譯期靜態多型（C++20 `Concepts`/CRTP）。
   - **Warm Path（10 µs ~ 數 ms）**：Journal 落盤、盤中 PnL/OTR 風控、行情 Gap 補包、Drop Copy 對帳、HDR Histogram 遙測聚合（絕不反壓 Hot Path）。
   - **Control / Cold Path（ms ~ 秒級）**：認證授權、稽核、參數編譯與歷史回測；控制面僅透過定長無鎖 Command Ring + RCU 雙緩衝於「事件邊界 / 安全點」切換版本，且將 `ControlAppliedEvent` 寫入 Journal。
2. **單一寫入者原則（Single-Writer）+ 無鎖 Ring**：每個委託簿、帳戶風控域、Session 序號皆僅有單一寫者；跨核透過 `alignas(64/128)` 防偽共享的 SPSC/SPMC Ring 傳遞不可變 POD 事件。
3. **事件溯源與 Bit-identical 確定性**：時間（`ClockConcept`）、傳輸（`TransportConcept`）皆由外部注入；Live、Replay、Backtest 共用**同一套核心程式碼**。價格一律採 `int64_t` 定點整數 ticks，禁用 `double`。
4. **交易安全不變量優先於極致微調**：Pre-trade 風控必須在送單前**同步**執行，以最壞情境 `P + PendingBuy ≤ MaxLong`、`P - PendingSell ≥ MaxShort` 計入在途單與硬體額度；撤單在收到明確 `Canceled` 前不得提早釋放額度；`Kill Switch` 須有多層獨立出口通道（策略 → 全域 → 硬體閘門 → 交易所 COD）。
5. **軟硬體整合採「額度安全 + One-Shot + 軟體大腦 / 硬體反射弧」**：軟體負責編譯與下發規則（含版本化 Double-Bank 原子切換），硬體執行規則並透過 DMA Audit Ring 回報 OMS；必配硬體額度分割/預扣、One-Shot 自動撤防與硬體心跳看門狗，防止軟硬體腦裂雙重下單。

---

## 三、整合推薦架構：四平面與軟硬體協同拓撲

```mermaid
flowchart TB
    EX["交易所撮合引擎 / Exchange Simulator<br/>(ITCH/SBE Multicast A/B + OUCH/FIX TCP)"]

    subgraph HW["L0–L1 硬體快路徑 / HAL (SwMock / Shm / Verilator RTL / PCIe FPGA)"]
        direction LR
        RX["RX MAC + PTP HW TS"] --> PARSE["Cut-Through Parser &<br/>Pre-armed Trigger CAM<br/>(One-Shot + Double-Bank)"]
        PARSE --> HWRISK["HW Inline Risk Gate<br/>(Quota + Kill + Watchdog)"]
        HWRISK --> TXP["TX Template Patcher"]
    end

    subgraph HOT["L2–L3 軟體快路徑 (SW Hot Path — isolcpus 綁核、零配置、零鎖)"]
        direction LR
        FEED["Feed Handler<br/>A/B 仲裁 + Zero-Copy 解碼"]
        BOOK["L2/L3 OrderBook<br/>(O(1) Ladder + Bitmap + Pool)"]
        STRAT["Multi-Strategy Container<br/>(Concepts 靜態派發 + 子帳本)"]
        EXEC["Execution Shard<br/>Inline Risk + STP + OMS + SOR"]
        FEED -->|"SPMC Sequenced Ring"| BOOK --> STRAT -->|"SPSC Intent Ring"| EXEC
    end

    subgraph WARM["L4 溫路徑 (Warm Path — 旁路零反壓)"]
        direction LR
        JRN["mmap Event Journal<br/>+ Snapshot + Standby 複寫"]
        REC["Gap 補包 & 三方對帳<br/>(Local / Venue / DropCopy)"]
        TEL["T0–T5 HDR Telemetry<br/>+ 盤中 PnL/OTR 監控"]
    end

    subgraph CTRL["L5–L6 控制面與離線面 (Control / Cold Path)"]
        direction LR
        CP["Control Server (gRPC/CLI)<br/>權限 / 稽核 / RCU 參數 / Rule Compiler"]
        KILL["獨立 OOB Kill Switch & Watchdog"]
        BT["Deterministic Replay &<br/>Queue-Position Backtester"]
    end

    EX -->|"Multicast A/B"| RX
    TXP -->|"HW Fast Order"| EX
    RX -->|"Kernel Bypass / Socket"| FEED
    PARSE -.->|"HW Audit DMA Ring"| EXEC
    EXEC -->|"Order Entry (OUCH/FIX)"| EX
    EX -->|"Execution Reports"| EXEC

    FEED -.->|"Ring Tap"| JRN
    EXEC -.->|"Ring Tap"| JRN
    EXEC -.->|"Probe Ring"| TEL
    JRN --> REC
    JRN --> BT

    CP -->|"Command Ring / RCU Ptr"| HOT
    CP -->|"MMIO Stage/Commit"| PARSE
    KILL -->|"最後出口閘門"| EXEC
    KILL -->|"BAR0 Kill Gate"| HWRISK
```

### 核心模組完整清單（整合三方補齊項目）
1. **基礎設施**：`TscClock`（`__uint128_t` 無除法校正 + PTP/SO_TIMESTAMPING）、`SlabObjectPool`、HugePages `SpscRing` / `SpmcSequencedRing`、`ChannelConcept`（直通/SHM 雙模式）、非阻塞二進位日誌器、商品主檔與交易日曆。
2. **行情與委託簿**：多源 A/B 仲裁與同序異文隔離、Snapshot + Incremental 無縫補包、$O(1)$ L2/L3 OrderBook（開放定址雜湊 + 侵入式物件池 + 階層式位元圖價梯 + 慢速 `std::map` 差分對照）。
3. **策略、風控與執行**：靜態多型多策略容器 + 執行時間 Watchdog、單 Cache Line Inline Pre-trade 風控（7 項同步檢查 + 最壞曝險預留 + 跨策略 STP）、64-bit 位元封裝 `ClientOrderId`、亂序容錯表驅動 OMS、多閘道 SOR + Session Striping + FIX/OUCH Session 層。
4. **控制面與高可用**：gRPC/CLI 認證與冪等指令、RCU Ping-Pong 參數熱更新、6 層 Kill Switch、`mmap` 分段 Event Journal（可選嚴格 WAL 對照實驗）、Warm Restart + 三方對帳（Local/Exchange/DropCopy）+ Hot Standby Fencing。
5. **軟硬體協同**：HAL 4 通道契約（MMIO Registers / Double-Bank Rule Table / Order Template / DMA Audit Ring）、Rule Compiler、額度切割與預扣防雙花協定、4 後端演進（`SwMock` → `ShmDevice` → `Verilator RTL` → `PCIe FPGA`）。
6. **驗證與觀測**：高擬真 FIFO 交易所模擬器（含網路損傷與故障注入）、確定性重播與 Queue-Position + Markout 回測、開迴路負載產生器、6 點 `TraceSpan` + HDR Histogram + `perf c2c` / `osnoise`、Codec Fuzzing + 混沌測試套件。

---

## 四、整合版 Phase 0–6 實作與學習路線圖

> 結合 **Astra 的不變量與門檻紀律**、**Carbon 的實戰架構與冷快取壓測**、以及 **Opus 的模組完整性**。每階段皆須保留三份證據：*可重現輸入輸出、故障處置測試、附環境參數的統計量測報表*。

| 階段 | 核心實作目標 | 關鍵學習主題 | 可量化驗收與 Benchmark 門檻 |
| :--- | :--- | :--- | :--- |
| **Phase 0**<br>地基、計時與黃金歷程<br>*(2–3 週)* | 專案骨架（CMake/Ninja/Sanitizers）、`TscClock`、`SpscRing`/`SpmcRing`、`SlabObjectPool`、HDR Histogram、非阻塞二進位 Logger；實作單核最小撮合器與 **Day-1 黃金撤單競態歷程**。 | Cache Hierarchy、MESI、False Sharing（128B 對齊）、C++ Memory Model（x86 vs ARM）、`rdtsc` 序列化與無配置紀律。 | • 快路徑 `operator new` 計數 = **0**<br>• 跨核 SPSC (64B) **P50 < 50 ns**、吞吐 > 20–30M/s<br>• 黃金歷程 100 萬事件重跑 10 次完全一致、過撤單競態（持倉 +6、餘量 0、單一新單）。 |
| **Phase 1**<br>最小閉環 MVP 與確定性重播<br>*(3–5 週)* | 獨立程序 `ExchangeSim`（FIFO + ITCH/OUCH 二進位協定）、Feed Decoder、$O(1)$ `L3OrderBook`（對照 `std::map` 差分驗證）、基礎做市策略、OMS 狀態機、事件定序與 Replay Runner。 | 定點整數價格、開放定址雜湊 + 侵入式鏈表 + Bitmap 價梯、表驅動 OMS 亂序狀態機、Event Sourcing 確定性設計。 | • 1,000 萬筆與參考簿 **100% 逐筆一致**<br>• L3 Book 更新 **P50 < 50–100 ns**<br>• 內部 Tick-to-Trade **P50 < 1–2 µs**（直通模式挑戰 < 500 ns）<br>• Live 與 Replay 輸出 SHA-256 **100% 一致**；Codec Fuzz 1 小時零崩潰。 |
| **Phase 2**<br>風控、控制面與崩潰對帳<br>*(4–5 週)* | 7 項同步 `InlinePreTradeRisk`、盤中 PnL/OTR 監控、多級 Kill Switch、Control Plane（Command Ring + RCU 雙緩衝熱調參 + 冪等稽核）、`mmap` Event Journal、行情 Snapshot+Incremental 補包、`Reconciler`。 | RCU / SeqLock 零鎖熱更新、最壞在途曝險計算、冪等性、Cancel-on-Disconnect、三方對帳與崩潰一致性（並對比非同步窗 vs 嚴格 WAL）。 | • Inline 風控 **P50 < 25–50 ns**<br>• 1k cmd/s 調參洪流下，快路徑 P99.9 劣化 **< 5%**<br>• 1,000 次跨關鍵點 `kill -9` 注入：**0 重複新單、0 部位錯帳**；1 萬未結單重建 **< 1–5 秒**。 |
| **Phase 3**<br>多源、多策略、多閘道與 HA<br>*(4–6 週)* | A/B 雙線仲裁（同序異文隔離）、雙交易所標準化、SHM 多程序匯流排（可與單線程直通切換）、多策略隔離與執行預算 Watchdog、跨策略 STP、FIX 4.4 + OUCH 多閘道 SOR & Session Striping、Primary/Standby HA + Fencing。 | Multicast A/B 仲裁、SPMC 慢消費者保護、64-bit 位元封裝 `ClientOrderId`、FIX Session 語意、跨市 Legging Risk、HA Fencing 防腦裂。 | • 單線 1% 丟包下 A/B 仲裁後漏包 **< 0.01%**（或零缺口）<br>• 開迴路壓測 50 萬筆/s 連跑 10 分鐘 0 未解釋遺失<br>• 暫停/殺死 1 策略不拖垮他策略（P99 劣化 ≤ 20%）<br>• 1,000 次急停鎖定出口 P99 **≤ 1 ms**；100 次 Failover 0 雙主。 |
| **Phase 4**<br>OS 調優與 Kernel Bypass<br>*(4–6 週)* | 原生 Linux 調校與 `SystemHealthChecker`、`perf` / `perf c2c` / `osnoise` 分析、**Sparse Burst 冷快取壓測 + `dry_run` Cache Warming**、LTO/PGO、實作 `AF_XDP`（UDP）與 DPDK / `ef_vi` Adapter；區分量測 `Lapp` 與 `Lwire`。 | `isolcpus`/`nohz_full`/C-states/NUMA/HugePages、NIC DMA 與 RSS、冷快取尾延遲效應、開迴路壓測與硬體時戳 `SO_TIMESTAMPING`/PTP。 | • Sparse Burst 下 **P99.9 / P50 比值收斂至 < 2.5–3×**<br>• **Astra 晉級紀律**：每項底層優化單獨 A/B 測試，最差輪 P99.9 改善 **≥ 20%** 或同延遲下容量增 **≥ 30%** 才納入<br>• `AF_XDP` 較標準 Socket 降低 **60%+** 網路延遲（有 `ef_vi` 挑戰 < 2 µs wire-to-wire）。 |
| **Phase 5**<br>軟硬體協同（HAL & Verilator RTL）<br>*(5–8 週)* | 實作 HAL 4 通道契約、Rule Compiler（靜態風控校驗 + 額度分割/預扣 + One-Shot 自鎖）、`SwMock` → `ShmDevice`（旁聽模式零差異）→ 4 模組 SystemVerilog RTL（`rx_parser` / `trigger_cam` / `risk_gate` / `tx_patcher`）+ **Verilator 聯合模擬**與波形驗證。 | 硬體 Cut-Through 管線、AXI4-Stream、MMIO Double-Bank 切換、PCIe DMA Ring、CPU/FPGA 額度防雙花協定、硬體看門狗。 | • 100 萬～1,000 萬組向量 RTL 與軟體參考模型 **0 差異**<br>• Verilator 模擬（250–322 MHz）規則觸發核心 **< 35–64 cycles（約 110–256 ns）**<br>• 10 萬次軟硬體交叉壓測 **0 超額、0 腦裂**；切斷軟體心跳後硬體看門狗 100% 鎖門。 |
| **Phase 6**<br>微結構回測、混沌工程與延伸<br>*(3–4 週)* | 確定性微結構回測器（含自身延遲模型、Queue Position 消耗模型、Markout Curve / Adverse Selection 分析）、15+ 劇本 `ChaosTestSuite`；選配接真實 Crypto Testnet（Shadow Mode）或上真實 FPGA 板卡（Corundum / Alveo）。 | 微結構逆向選擇成本、延遲敏感度曲線、系統不變量混沌驗證；進階可延伸至期權 Greeks、跨機 Aeron 複寫。 | • 單核歷史 L3 重播吞吐 **> 500 萬 events/s**<br>• 15+ 混沌故障劇本 **100% 自動通過**，零死鎖、零風控穿透。 |

---

## 五、開工前必須先拍板的 5 個關鍵決策

1. **目標市場與協定模型**：
   - *推薦*：以「傳統集中式交易所二進位無加密模型（ITCH/OUCH/FIX/SBE + 自建模擬器）」為核心，後期可選掛 Crypto Testnet 閘道跑真實市場 Shadow Mode。
2. **開發與量測平台**：
   - *推薦*：日常寫碼與單元測試可在現有 macOS（Apple Silicon）進行，但 Phase 4 的絕對尾延遲與 Kernel Bypass 需備一台**原生 Linux x86-64 實體機**（勿用 VM/雲端共享機量奈秒）。
3. **核心程式語言**：
   - *推薦*：**C++20/23** 作為核心（與 Verilator RTL、DPDK、`ef_vi` 生態無縫對接）+ Python 負責分析與控制面腳本；若想練 Rust，建議整套核心統一用 Rust，避免初期混養兩套核心。
4. **部署拓撲與持久性目標**：
   - *推薦*：抽象 `ChannelConcept`，Phase 0–2 用單程序事件迴圈保證除錯與確定性，Phase 3 切出 HugePages SHM 多程序匯流排；持久化預設採 `mmap` 非同步日誌 + 交易所對帳（Phase 2/4 同步做嚴格 WAL 延遲對照實驗）。
5. **軟硬體整合投入深度**：
   - *推薦*：做到 **C++ HAL + 軟體模擬 + Verilator (SystemVerilog) 週期精確聯合模擬**（零硬體花費即可學到 85% 以上硬體快路徑精髓），真板卡（Solarflare / FPGA）留待 Phase 5 結束再依興趣決定。

---

## 六、精選 10 大避坑備忘（開始寫第一行程式前必讀）

1. **不要只看平均延遲，也不要只做滿載壓測**：冷快取（市場安靜數十 ms 後突發大單）與開迴路突發負載下的 P99.9 / Max 才是生死線。
2. **禁止在快路徑藏進 `malloc`、syscall 或例外**：測試期覆寫全域 `operator new` 在 `armed` 後直接 `abort()` 強制把關。
3. **無鎖 Ring 必防 False Sharing 與 ARM 弱記憶體序陷阱**：游標以 `alignas(64/128)` 隔離並快取對端索引；在 Apple Silicon + TSan 下測試能抓出 x86 TSO 掩蓋的記憶體序 Bug。
4. **價格嚴禁 `double`**：一律用 `int64_t` 定點 ticks，金額乘法防溢位。
5. **不可把「送出撤單」當成「已撤單」**：`PendingCancel` 期間仍可能收到 `Fill`，未收到確定終態前絕不可釋放風控額度。
6. **不可把「斷線/逾時」當成「拒單」**：直接往另一閘道重送會導致雙重下單；必列 `Unknown`、保留額度並查證對帳。
7. **不同市場的序號不可拿來去重**：只有同一邏輯頻道的 A/B 冗餘線才共用序號；行情 Snapshot 與增量接合點錯誤會造成「靜默錯簿」（比崩潰更危險）。
8. **CPU 與 FPGA 絕不可共享同一份延遲更新的額度各自放行**：必須切分/預扣額度並配 One-Shot 與硬體看門狗，調回額度須「凍結 → 排清 → 對帳 → 收回」。
9. **HA 的 Split-Brain 比短暫停機致命百倍**：無法證明舊主已被隔離（Fencing）前，備機嚴禁送單。
10. **先做對、能重播、有尺規，再做極致優化**：過早引入 DPDK 或 FPGA 會把正確性 Bug 與硬體除錯混成一團，失去因果歸因能力。

---

---

## 七、已拍板之延伸架構定案（Phase 0 起生效）

經架構審閱拍板，以下兩大定案作為全系統（Phase 0–6）之統一契約，自 Phase 0 起即落實於資料結構與介面抽象中：

### 7.1 多程序拓撲、6 階段生命週期與單一重啟容錯

Phase 0–2 採單程序事件迴圈直通模式以簡化除錯與確保 100% 確定性重播；Phase 3 啟用 Shared Memory（SHM）多程序部署。兩者共用編譯期 **`ChannelConcept`** 抽象，業務核心（OrderBook / Strategy / Risk / OMS）程式碼零改動切換。

#### 程序角色拓撲（1 個內建 Supervisor + 7 類工作程序）
| 程序名稱 | 實例數 | 職責與邊界 |
| :--- | :--- | :--- |
| **`llts-supervisor`** | `1`（內建） | 系統總管：建立/初始化 SHM 區域與單調遞增 `boot_epoch`、依階段順序拉起與監控所有工作程序、執行健康檢查、單一程序重啟與異常連鎖隔離。 |
| **`llts-journald`** | `1` | 旁路掛載各 Ring Tap，負責將所有事件以 append-only 方式寫入分段 `mmap` Event Journal 並管理週期性 Snapshot（絕不反壓快路徑）。 |
| **`llts-telemetryd`** | `1` | 旁路消費 Probe Ring 與監控指標，彙整 T0–T5 HDR 延遲直方圖、環形緩衝區水位與系統健康度。 |
| **`llts-ctrl`** | `1` | 控制面伺服器（CLI / gRPC）：處理認證、稽核日誌、RCU 參數熱更新指令、全域 `ARM_TRADING` 狀態與獨立 OOB Kill Switch。 |
| **`llts-md-gw`** | `×M`（依市場/頻道） | 行情閘道：負責交易所網路連線、A/B 雙線仲裁、協定解碼，於邊界轉換為內部通用事件後寫入 SPMC 行情匯流排。 |
| **`llts-ord-gw`** | `×K`（依交易所/Session） | 報單閘道：負責 OUCH/FIX Session 序號維護、協定編解碼、斷線保護（Cancel-on-Disconnect）與交易所回報轉譯。 |
| **`llts-core`** | `×帳戶風控域` | 核心執行分片：單一寫者維護委託簿視圖、Pre-trade 同步風控（最壞曝險預留）、跨策略 STP、OMS 狀態機與對帳引擎。 |
| **`llts-strategy`** | `×N`（策略隔離） | 獨立策略程序：訂閱行情與回報，輸出 `OrderIntent` 交由 `llts-core` 審批與路由；單一策略崩潰或逾時不影響其他策略與核心風控。 |

#### 6 階段啟動順序（預設全程 `TRADING = LOCKED`）
```mermaid
flowchart LR
    S0["Stage 0<br/>llts-supervisor<br/>建 SHM 與 boot_epoch"] --> S1["Stage 1<br/>journald / telemetryd / ctrl<br/>掛載 Tap 與控制面"]
    S1 --> S2["Stage 2<br/>md-gw / ord-gw<br/>建立連線、Session 與初簿"]
    S2 --> S3["Stage 3<br/>llts-core<br/>重播 Journal + 三方對帳<br/>清零 Unknown 單"]
    S3 --> S4["Stage 4<br/>llts-strategy<br/>載入模型與冷快取暖機"]
    S4 --> S5["Stage 5<br/>ARM_TRADING<br/>人工/規則解鎖送單"]
```
- **Stage 0**：`llts-supervisor` 建立 SHM 區段、寫入新 `boot_epoch`，初始化全域交易閘門為 `TRADING = LOCKED`。
- **Stage 1**：拉起 `llts-journald`、`llts-telemetryd`、`llts-ctrl`，確認旁路 Tap 與控制指令通道就緒，確保後續所有事件完整留痕。
- **Stage 2**：拉起 `llts-md-gw (×M)` 與 `llts-ord-gw (×K)`，完成行情建簿（Snapshot + Incremental 對齊）與報單 Session 登入（仍鎖定新單送出）。
- **Stage 3**：拉起 `llts-core (×帳戶風控域)`，重播 Event Journal 重建本地狀態，並與 `ord-gw` / 交易所執行三方對帳，直到所有 `Unknown` 委託與持倉差異完全清零。
- **Stage 4**：拉起 `llts-strategy (×N)`，完成參數載入與歷史/即時行情暖機（此階段送出的意圖僅驗證或丟棄，不放行上交易所）。
- **Stage 5**：前置健康檢查全綠後，由 `llts-ctrl` 下發 `ARM_TRADING` 指令解除鎖定，正式進入實盤交易。

#### 單一程序重啟、崩潰隔離與 `producer_epoch`
- **所有工作程序皆支援單一重啟**：無須整機重開即可獨立復原單一故障節點。
- **單一 `llts-strategy` 崩潰隔離**：`llts-supervisor` 與 `llts-core` 偵測心跳逾時或程序退出後，`llts-core` 立即鎖定該策略通道並批次撤銷其所有在途殘單，其餘策略與核心服務零中斷。
- **`llts-core` 崩潰處置**：監測到 `llts-core` 異常時，優先通知 `llts-ord-gw` 立即鎖定新單入口（`LOCK_NEW_ORDERS`）但**刻意保留既有交易所連線與 Session**；待 `llts-core` 重啟完成 Journal 重播後即可在毫秒～秒級內透過既有連線完成三方對帳並恢復運作，避免不必要的斷線重連與 Session 序號重置風險。
- **SHM 生產者世代隔離（`producer_epoch`）**：每條 SHM Ring 標頭皆內嵌單調遞增之 `producer_epoch`。當生產者程序崩潰並由 `supervisor` 重啟時，新實例遞增 `producer_epoch` 並重置發佈水位；消費者可立即偵測世代切換，隔離舊程序可能殘留的半寫（torn write）狀態並觸發重同步/對帳流程。

---

### 7.2 內部通用訊息格式（Canonical Format & Multi-Slot Spanning）

遵循**「邊界轉換、核心統一（Translate at the Edge, Canonical at the Core）」**原則：外部各交易所協定（ITCH / OUCH / FIX / SBE 等）僅在 `md-gw` / `ord-gw` 邊界進行解碼與封裝，系統內部所有 Ring、Journal、Core、Strategy、Replay 一律使用統一的二進位通用事件格式（由單一事實來源 `schema/canonical_events.yaml` 自動生成 C++ 與 Python 定義）。

#### 基本布局與編碼規約
- **64-byte Block 基本單位**：Ring 儲存區由 2 的冪次個 64B Block 構成；所有訊息皆為 `Trivially Copyable` POD 結構、嚴禁指標（零 pointer）、固定 **Little-Endian** 編碼，價格一律採 `int64_t` 定點整數 ticks。
- **統一 `EventHeader`（24 Bytes）**：
  - `seq` (`uint64_t`)：頻道內單調遞增事件序號
  - `ts_ns` (`uint64_t`)：事件奈秒時間戳（硬體時鐘校正或模擬時鐘）
  - `type` (`uint16_t`)：事件型別列舉
  - `flags` (`uint16_t`)：位元旗標，核心定義包含：
    - `FLAG_END_OF_PACKET`：標示交易所單一封包/撮合交易之最後一筆事件，策略僅於此邊界觸發 `on_book()`，防止讀到半更新的 Torn Book
    - `FLAG_BATCH_CONT`：標示批次事件尚未結束，仍有後續同原子批次事件緊隨其後
    - `FLAG_REPLAY`：標示該事件來自歷史重播或 Journal 復原
    - `FLAG_STALE`：標示上游行情過期、缺口或連線異常降級狀態
  - `src_id` (`uint16_t`)：來源市場/閘道/策略識別碼
  - `schema_ver` (`uint8_t`)：訊息結構版本號
  - `slot_count` (`uint8_t`)：本幀佔用之連續 64B Block 數量（`1` 或 `4`）
- **編譯期 Schema 雜湊（`SCHEMA_HASH`）**：由 YAML 規格計算產生 64-bit 雜湊常數，嵌入 C++/Python 程式碼、SHM Ring 標頭與 Event Journal 檔頭，於啟動、掛載與重播時強制校驗，徹底杜絕版本錯配造成的靜默解碼錯誤。

#### 跨槽連續幀（Multi-Slot Spanning）與零拷貝環形映射
| 槽數 (`slot_count`) | 總大小 | 對齊特性 | 涵蓋訊息型別 |
| :---: | :---: | :--- | :--- |
| **`1`** | **64 Bytes** | 單一 64B Block（半條 Apple Silicon Cache Line） | 逐筆與控制事件：`MarketDeltaEvent`（L3/L2 單筆增量與成交）、`OrderIntent`、`ExecutionReport`、`ControlCommand`、`HwAuditEvent` |
| **`4`** | **256 Bytes** | 4 × 64B = **2 × 128B Apple Silicon Cache Lines** | 原生五檔快照：`MarketBook5Snapshot`（買五/賣五 `PriceQty[5]`、有效買賣檔位計數/遮罩、當包最新成交價量與累計成交量摘要） |

- **跨尾端零拷貝（Magic Ring Buffer）**：為使佔用 4 個 64B 槽（256B）的 `MarketBook5Snapshot` 即使落在環形緩衝區尾端折返處，依然能以連續指標直接零拷貝讀寫，SHM/Ring 底層於 macOS 採用 `mach_vm_remap`（Linux 採用 `mmap`）將同一塊頁對齊緩衝區（如 Apple Silicon 16KB page = 256 × 64B slots 的整數倍）雙倍連續映射至相鄰虛擬位址空間；對於無虛擬記憶體鏡像的受限環境，則提供自動填入 Padding Slot 的安全回退路徑。

---

*附註：三位規劃者的原始完整對話（`Astra` / `Gemini Carbon` / `Opus`）皆保留在這次規劃中，若想針對任一子題（例如 L3 OrderBook 記憶體設計、FIX/OUCH 狀態機細節、或 Verilator RTL 模組介面）請特定模型繼續深挖，直接告訴我即可透過原對話追問。*
