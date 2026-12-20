# 低延遲交易系統框架（LLTS）— 三方架構規劃彙整與整合藍圖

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

*附註：三位規劃者的原始完整對話（`Astra` / `Gemini Carbon` / `Opus`）皆保留在這次規劃中，若想針對任一子題（例如 L3 OrderBook 記憶體設計、FIX/OUCH 狀態機細節、或 Verilator RTL 模組介面）請特定模型繼續深挖，直接告訴我即可透過原對話追問。*
