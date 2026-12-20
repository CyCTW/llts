# 各階段實測報告與學習紀錄索引

本頁作為 LLTS 從 Phase 0 至 Phase 6 每一階段的**工程實測報表、基準測試數據、故障注入驗證與漸進式學習筆記**統一索引。

依循本專案的工程紀律，每一階段結案晉級前皆須補齊三份可驗證證據：
1. **確定性證據**：可重現之輸入事件流與輸出狀態雜湊（SHA-256）。
2. **故障安全證據**：崩潰注入、競態條件與風控不變量自動化測試報告。
3. **效能尺規證據**：附帶硬體型號、編譯旗標、負載模式與開迴路 HDR Histogram 分位數（P50 / P90 / P99 / P99.9 / Max）之量測報表。

---

## Phase 0：地基、計時與黃金歷程 {#phase-0}

::: info 狀態：實作進行中（分支 `phase-0`）
目前正於獨立開發分支 `phase-0` 進行 C++20/23 核心骨架、計時子系統、128B 對齊無鎖 SPSC/SPMC Ring、`SlabObjectPool`、HDR Histogram 與 Day-1 黃金撤單競態歷程實作與 Apple Silicon 基準驗證。實作完成並合入主線後，詳細實測數據與學習筆記（對應倉庫 `docs/phase0-learning-notes.md`）將同步收錄於此。
:::

**預計驗收紀錄項目：**
- `TscClock`（Apple Silicon `cntvct_el0`）與 `clock_gettime` 精度與開銷對比
- 64B 跨核 SPSC Ring 在 64B vs 128B 對齊下之吞吐與 P50/P99.9 延遲對照（量化 Apple Silicon False Sharing 影響）
- 黃金撤單競態歷程 100 萬事件 10 次重跑 Bit-identical 驗證報告
- `armed` 狀態全域 `operator new == 0` 斷言驗證

---

## Phase 1：最小閉環 MVP 與確定性重播 {#phase-1}

- **狀態**：待啟動（依賴 Phase 0 驗收通過）
- **預計收錄**：`exchange-sim` 協定編解碼 Fuzz 報告、`L3OrderBook` vs `std::map` 1,000 萬筆差分驗證報告、Magic Ring Buffer 256B 五檔快照吞吐量測、直通模式 `Lapp` Tick-to-Trade HDR 分位數。

---

## Phase 2：風控、控制面與崩潰對帳 {#phase-2}

- **狀態**：待啟動
- **預計收錄**：7 項同步 `InlinePreTradeRisk` 納秒級剖析、1,000 cmd/s RCU 熱調參洪流對快路徑 P99.9 影響測試、1,000 次 `kill -9` 崩潰注入與三方對帳報告、非同步 `mmap` Journal vs 嚴格 `fdatasync` WAL 延遲對照實驗。

---

## Phase 3：多源、多策略、多閘道與 HA {#phase-3}

- **狀態**：待啟動
- **預計收錄**：`llts-supervisor` Stage 0–5 啟動與 8 程序崩潰隔離實測、A/B 雙線 1% 丟包仲裁補包報告、單策略殺死批撤殘單隔離實測、100 次 HA Failover Fencing 零雙主驗證。

---

## Phase 4：OS 調優與 Kernel Bypass {#phase-4}

- **狀態**：待啟動
- **預計收錄**：Sparse Burst 冷快取壓測與 `dry_run` Cache Warming 前後 P99.9/P50 收斂比對、單變量 A/B 優化晉級表、原生 Linux 實體機 `Socket` vs `AF_XDP` vs `DPDK`/`ef_vi` `Lwire` 實測對照。

---

## Phase 5：軟硬體協同（HAL & Verilator RTL） {#phase-5}

- **狀態**：待啟動
- **預計收錄**：`SwEmulatedHal` / `ShmDevice` 旁聽零差異報告、4 模組 SystemVerilog RTL Verilator 週期精確波形（RX→TX 週期數分析）、10 萬次 CPU/FPGA 額度硬分割交叉壓測與 5ms 看門狗斷心跳鎖門驗證。

---

## Phase 6：微結構回測、混沌工程與延伸 {#phase-6}

- **狀態**：待啟動
- **預計收錄**：單核 500 萬+ events/s 歷史重播基準、Markout Curve 與延遲敏感度分析報告、15+ 劇本 `ChaosTestSuite` 全自動通過紀錄。
