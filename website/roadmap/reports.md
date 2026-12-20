# 各階段實測報告與學習紀錄索引

本頁作為 LLTS 從 Phase 0 至 Phase 6 每一階段的**工程實測報表、基準測試數據、故障注入驗證與漸進式學習筆記**統一索引。

依循本專案的工程紀律，每一階段結案晉級前皆須補齊三份可驗證證據：
1. **確定性證據**：可重現之輸入事件流與輸出狀態雜湊（SHA-256 / 狀態雜湊）。
2. **故障安全證據**：崩潰注入、競態條件與風控不變量自動化測試報告。
3. **效能尺規證據**：附帶硬體型號、編譯旗標、負載模式與分位數（P50 / P90 / P99 / P99.9）之量測報表。

---

## Phase 0：地基、計時與黃金歷程 {#phase-0}

::: tip 狀態：已完成 ✅（Apple M3 實測全數達標並合入 `main`）
已完成全部 C++23 核心地基、單源 YAML→C++23/Python 協定產生器、16KB `mach_vm_remap` Magic Ring Buffer、128B 防偽共享無鎖 SPSC/SPMC、ARM64 + TSan 無鎖驗證、Day-1 黃金撤單競態 8 處崩潰復原，以及 Apple M3 完整實測基準。

👉 **[閱讀完整報告：Phase 0 實作與 Apple M3 實測學習筆記](/roadmap/phase-0)**
:::

| 核心驗收指標 | 門檻目標 | Apple M3 實測結果 | 狀態 |
| :--- | :--- | :--- | :---: |
| 熱路徑動態記憶體配置（1,000 萬次） | `operator new == 0` | **`0` 次**（`7.61 ns/iter`） | ✅ |
| 64B 跨核 SPSC 單向延遲 / 吞吐 | `P50 < 50 ns` / `> 20–30 M/s` | **`P50 = 41 ns`、`P99.9 = 62 ns`、`31.56 M/s`**（較 Naive 降 `2.02×`） | ✅ |
| 256B 原生五檔 Magic Ring 跨頁尾零拷貝 | 零拷貝無撕裂 | **`88.58 M/s`（`22.68 GB/s`）、`P50 = 42 ns`** | ✅ |
| `HardwareClock::now_ns()`（`cntvct_el0`） | 無除法線性校準 | **`0.81 ns/call`**（較 `clock_gettime` 快 `16.8×`，誤差 `+0.86 ppm`） | ✅ |
| Day-1 黃金撤單競態 + 100 萬事件重播 | 任意邊界復原 + 10 次一致 | **8/8 崩潰邊界全過**（持倉 `+6`、餘量 `0`、單一新單）+ **10/10 Bit-identical** | ✅ |
| Debug (ASan+UBSan) / TSan / Release 驗證 | 0 warnings / 0 data races | **ASan+UBSan 5/5、TSan 4/4、Release 5/5 全綠** | ✅ |

---

## Phase 1：最小閉環 MVP 與確定性重播 {#phase-1}

::: tip 狀態：已完成 ✅（Apple M3 實測全數達標並合入 `main`）
已完成 MoldUDP64/ITCH & SoupBinTCP/OUCH 零拷貝編解碼與預組裝樣板、`O(1)` 兩層 64-bit 位元圖 L3 委託簿（對照 `std::map` 1,000 萬筆差分 100% 一致）、高擬真 FIFO 交易所模擬器、64-bit `ClientOrderId`、11×7 表驅動亂序容錯 OMS、庫存偏置做市策略 MVP、1,000 萬筆事件 × 10 次 SHA-256 確定性重播與真實 POSIX UDP+TCP Socket 閉環。

👉 **[閱讀完整報告：Phase 1 實作規格與 Apple M3 實測學習筆記](/roadmap/phase-1)**
:::

| 核心驗收指標 | 門檻目標 | Apple M3 實測結果 | 狀態 |
| :--- | :--- | :--- | :---: |
| 1,000 萬筆 L3 委託簿差分驗證 | 與 `std::map` 100% 一致 | **1,000 萬次 BBO + 100,001 次前五檔雜湊 100% 一致** | ✅ |
| `L3OrderBook` 更新延遲與加速比 | `P50 < 50–100 ns` / 零配置 | **平均 `14.37 ns/op` (`69.61 M/s`, 較 `std::map` 快 `2.49×`), `P50 = 41 ns`, `P99.9 = 84 ns`, `alloc = 0`** | ✅ |
| 外部二進位編解碼開銷與 Fuzz | 100 萬+ 畸形封包 0 崩潰 | **ITCH 解碼 `4.67 ns` / OUCH 樣板 `1.04 ns`；120 萬組畸形封包 Fuzz 0 崩潰 / 0 UB / 0 配置** | ✅ |
| 端到端內部 `Lapp` Tick-to-Trade | `P50 < 500 ns` / `new == 0` | **平均 `74.36 ns/tick` (`13.45 M/s`), `P50 = 83 ns`, `P99.9 = 125 ns`, `operator new = 0`** | ✅ |
| 1,000 萬事件 × 10 次確定性重播 | Live/Replay SHA-256 100% 一致 | **Live == Replay + 1,000 萬事件 × 10 次 100% Bit-identical SHA-256** | ✅ |
| POSIX Loopback UDP+TCP 閉環 | 實機 Socket 拆黏包端到端 | **UDP+TCP 閉環全過（含刻意分片拆包），Full RTT `P50 = 22.53 µs`, `P99 = 35.84 µs`** | ✅ |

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
