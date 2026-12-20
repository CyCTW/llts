---
layout: home

hero:
  name: "LLTS 架構規格書"
  text: "低延遲交易系統框架"
  tagline: "從零打造、兼顧工業級安全不變量與機械同情的 C++20/23 + SystemVerilog 低延遲交易系統工程規格與漸進式學習紀錄"
  actions:
    - theme: brand
      text: 開始閱讀架構總覽
      link: /architecture/overview
    - theme: alt
      text: 內部二進位協定規格
      link: /specs/canonical-protocol
    - theme: alt
      text: Phase 0–6 實作路線
      link: /roadmap/phases
    - theme: alt
      text: 全專案總結
      link: /roadmap/summary

features:
  - icon: "⚡"
    title: 四執行平面嚴格隔離
    details: 切分 HW Fast Path（數十 ns）、SW Hot Path（百 ns ~ 數 µs）、Warm Path（10 µs ~ 數 ms）與 Control/Cold Path，確保慢路徑永不反壓快路徑。
    link: /architecture/overview
    linkText: 檢視四執行平面設計
  - icon: "🛡️"
    title: 多程序隔離與六階段啟動閘門
    details: 1 個 llts-supervisor 搭配 7 類工作程序，無 syscall SHM 心跳看門狗、Stage 0–5 就緒閘門，單策略崩潰自動批撤殘單且不影響他策略。
    link: /architecture/process-lifecycle
    linkText: 檢視程序拓撲與崩潰矩陣
  - icon: "📦"
    title: 64B Block POD 通用二進位協定
    details: 邊界轉換、核心統一；支援 64B 單槽事件與 256B 原生五檔 Snapshot，搭配 Magic Ring Buffer 雙倍虛擬位址鏡像與 YAML 單一事實來源程式碼生成。
    link: /specs/canonical-protocol
    linkText: 檢視二進位協定規格
  - icon: "🔧"
    title: 同步風控、表驅動 OMS 與崩潰對帳
    details: 涵蓋 O(1) L3 委託簿、7 項同步 Pre-trade 風控、多層獨立 Kill Switch 與 sticky OOB 閘門、RCU 雙緩衝熱更新與 mmap Journal 崩潰對帳。
    link: /specs/core-modules
    linkText: 檢視核心子系統規格
  - icon: "🔌"
    title: HAL 四通道與 Verilator RTL 協同
    details: 大腦皮質（軟體）與脊髓反射弧（硬體）分工；CPU/FPGA 額度硬分割、One-Shot 自鎖、5ms 硬體看門狗，演進至 4 模組可綜合 SystemVerilog RTL。
    link: /specs/hw-sw-codesign
    linkText: 檢視軟硬體協同規格
  - icon: "📐"
    title: 嚴謹量測紀律與 Phase 0–6 路線
    details: 區分 Lapp / Lwire / RTT、開迴路負載產生器防 Coordinated Omission、Sparse Burst 冷快取壓測與 Day-1 黃金撤單競態歷程。
    link: /roadmap/phases
    linkText: 檢視實作路線與量測尺規
---

## 專案核心定位

**LLTS（Low-Latency Trading System Framework）** 是一套從零構築的系統工程專案，目標在於把機構級低延遲交易系統（Low-Latency / Ultra-Low-Latency Trading System）的核心不變量、機械同情（Mechanical Sympathy）與軟硬體協同設計，沉澱為**可驗證、可重播、可漸進學習**的工程規格與參考實作。

本規格書整合三份獨立深度架構規劃（**GPT-6.3-Astra** 的正確性不變量與統計紀律、**Gemini Carbon** 的 C++20/RTL 實戰藍圖與冷快取壓測、**Claude Opus 5.5** 的全模組完整度與合規框架），作為 Phase 0 至 Phase 6 全程開發的**單一工程準則**。

---

## 已拍板技術棧與邊界決策

| 決策構面 | 已拍板規格 | 設計考量與演進預留 |
| :--- | :--- | :--- |
| **目標市場與協定模型** | 純傳統集中式交易所二進位無加密模型（**ITCH / OUCH / FIX**；**SBE 規劃中、尚未實作**）+ 自建高擬真 FIFO 撮合模擬器 `exchange-sim` | 聚焦確定性微結構、低延遲二進位編解碼與雙線仲裁；macOS 驗證環境以 SHM / Loopback 模擬傳輸、COD 為模擬交易所選項（GW-05），後期可選掛 Crypto Testnet 閘道執行 Shadow Mode。 |
| **核心程式語言** | **C++20/23**（核心引擎、模擬器、HAL）+ **Python**（Schema 程式碼產生器、控制面腳本、HDR/Markout 數據分析） | 與 Verilator C++ 聯合模擬、DPDK、`AF_XDP`、Solarflare `ef_vi` 生態無縫對接，避免初期混養兩套系統語言核心。 |
| **開發與驗證平台** | **macOS（Apple Silicon / ARM64）** 全程開發與核心驗證 | 利用 ARM64 弱記憶體序在開發期即暴露 x86 TSO 容易掩蓋的 Acquire/Release 與 128B False Sharing 缺陷；Linux `isolcpus` / `AF_XDP` / `ef_vi` 層預留抽象介面，待需要真實網卡線速量測時於原生 Linux x86-64 實體機驗證。 |
| **部署與通訊拓撲** | 並存 **單程序直通管線（`TradingPipeline`）** 與 **多程序 SHM 節點（`llts_node`）** 兩套組裝，共用領域模組與 POD 訊息格式 | 單程序管線用於確定性重播、微結構回測與 Phase 0–2/6 驗證；多程序節點驗證角色崩潰隔離與 SHM 匯流排（`MultiStrategyCore` 已內嵌 Tier 1 `InlinePreTradeRisk`）。`ChannelConcept` 零改動切換仍屬規劃，是否收斂為單一核心待組 C 拍板（見[總體架構](/architecture/overview#channel-concept)）。 |
| **軟硬體整合深度** | **HAL 四通道契約** + `SwEmulatedHal` → `ShmDevice` → **Verilator SystemVerilog RTL** 週期精確聯合模擬 | 零實體板卡成本即可完整實作 Cut-Through Parser、CAM Trigger、Inline Risk Gate、TX Patcher 與防腦裂額度協定；實體 PCIe FPGA（Corundum / Alveo）作為 Phase 6 選配延伸。 |

---

## 四大核心設計公理

1. **正確性與安全不變量高於一切微調**：
   - 未通過最壞在途曝險檢查（`P + PendingBuy ≤ MaxLong`、`P - PendingSell ≥ MaxShort`）的委託不得離站；未收到交易所明確終態（`Canceled` / `Rejected` / `Filled`）前不得提前釋放風控額度。
   - 任何不確定的斷線或逾時事件必標記為 `Unknown` 並鎖定對應額度，嚴禁猜測重送造成雙重下單。
2. **確定性優先（Bit-identical Determinism）**：
   - 外部時鐘（`ClockConcept`）與傳輸層（`TransportConcept`）完全由依賴注入提供；在單程序 `TradingPipeline` 範圍內，Live、Deterministic Replay、Microstructure Backtest 共用**同一份核心程式碼**並逐位元一致；多程序 `llts_node` 則由混合式記錄（core WAL + md-gw 原始行情）搭配 `llts_node replay` 重建並逐筆比對核心決策（詳見[核心 WAL 反壓與混合 Journaling](/specs/journal-backpressure#replay)）。
   - 所有價格與金額皆採用 `int64_t` 定點整數 ticks，中間名目乘法以 `__int128` 保護，全面禁用 `float` / `double`。
3. **快慢嚴格隔離與零動態配置**：
   - SW Hot Path 啟動完成後進入 `armed` 狀態，透過 `AllocationGuard` 強制熱路徑（單程序管線與多程序節點之 `md-gw`/`strategy`/`core`/`ord-gw`）`operator new` 計數為 0，並禁用 Mutex 鎖、C++ 例外與格式化字串日誌（macOS 預設為 idle-sleep，`--spin` 為無 syscall 忙等；ARC-03 / ARC-04）。
   - 遙測（Telemetry）與控制面（Control Plane）旁路運作；多程序節點核心 WAL 採有界反壓＋`CANCEL_ONLY` 明確降級、絕不自旋卡死（見[核心 WAL 反壓與混合 Journaling](/specs/journal-backpressure)）。
4. **先建尺規，再做最佳化**：
   - 以開迴路（Open-Loop）負載產生器搭配 Sparse Burst 冷快取壓測取代誤導性的閉迴路平均延遲測試。
   - 每項底層微調都必須獨立 A/B 實測並跨過統計晉級門檻（最差輪 P99.9 改善 ≥ 20% 或同尾延遲下容量增 ≥ 30%），否則退回以維護程式碼可讀性。

---

## 快速章節導覽

| 章節 | 文件路徑 | 核心內容摘要 |
| :--- | :--- | :--- |
| **01. 系統總體架構** | [總體架構與四執行平面](/architecture/overview) | 四執行平面職責與延遲預算、五大架構鐵律、`ChannelConcept` 與雙拓撲的現況與規劃、三方規劃精華對照 |
| **02. 多程序生命週期** | [多程序拓撲、生命週期與崩潰隔離](/architecture/process-lifecycle) | `llts-supervisor` + 7 類工作程序職責邊界、Stage 0–5 啟動閘門、8 程序崩潰隔離矩陣、SHM `producer_epoch` 防半寫 |
| **03. 內部二進位協定** | [內部通用二進位訊息格式規格](/specs/canonical-protocol) | 64B Block POD、`EventHeader` 與 `flags` 批次防 Torn Book、5 大單槽事件、256B 原生五檔 Snapshot 與 Magic Ring Buffer、YAML 程式碼生成 |
| **04. 核心子系統規格** | [核心子系統、風控、OMS 與對帳](/specs/core-modules) | 12 大模組完整規格：`TscClock`、SPSC/SPMC、`SlabObjectPool`、A/B 仲裁、O(1) OrderBook、7 項同步風控、6 層 Kill Switch、OMS/SOR、RCU、Journal 三方對帳 |
| **04b. Core WAL 反壓與重播** | [核心 WAL 反壓、混合 Journaling 與離線重播](/specs/journal-backpressure) | 與原 Ring Tap 方案差異、入列 / 附加 / 持久化三種保證、50 % 告警與 75 % `CANCEL_ONLY`、GAP 標記、崩潰恢復、`llts_node replay` 範圍與限制 |
| **05. 軟硬體整合設計** | [軟硬體整合 HAL 與 Verilator RTL](/specs/hw-sw-codesign) | HAL 四通道記憶體佈局、CPU/FPGA 額度硬分割防雙花、One-Shot 與 5ms 硬體看門狗、4 模組 SystemVerilog RTL 與 Verilator 聯合模擬 |
| **06. 路線圖與量測尺規** | [Phase 0–6 學習路線、尺規與避坑指南](/roadmap/phases) | `Lapp`/`Lwire`/`RTT` 量測紀律、Day-1 黃金撤單競態歷程、Phase 0–6 量化驗收門檻、10 大避坑指南與書單 |
| **07. 實測報告索引** | [各階段實測報告與學習紀錄](/roadmap/reports) | Phase 0（已完成 ✅，[實測報告](/roadmap/phase-0)）、Phase 1（已完成 ✅，[實測報告](/roadmap/phase-1)）、Phase 2（已完成 ✅，[實測報告](/roadmap/phase-2)）、Phase 3（已完成 ✅，[實測報告](/roadmap/phase-3)）、Phase 4（已完成 ✅，[實測報告](/roadmap/phase-4)）、Phase 5（已完成 ✅，[實測報告](/roadmap/phase-5)）、Phase 6（已完成 ✅，[實測報告](/roadmap/phase-6)）實驗數據、學習筆記與基準測試結果索引 |
| **08. 全專案總結** | [Phase 0–6 架構、M3 實測與未完成事項](/roadmap/summary) | 架構總覽圖、各階段 Apple M3 關鍵數據、彙整所有已知限制，以及換到 Linux / 真實硬體時建議的下一步 |
