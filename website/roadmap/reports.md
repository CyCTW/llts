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

::: tip 狀態：已完成 ✅（Apple M3 實測並合入 `main`）
已完成 7 項同步 `InlinePreTradeRisk`、盤中監控與多層 Kill Switch（開機預設鎖定 + Dead-man COD）、`cmd_id` 冪等控制面與 RCU 無鎖熱調參、`mmap` 分段 Journal（`AsyncMmap` vs `StrictWal`）與原子 Snapshot、行情 Snapshot+Incremental 補包，以及 1,000 次 `kill -9` 崩潰三方對帳。

👉 **[閱讀完整報告：Phase 2 實作規格與 Apple M3 實測學習筆記](/roadmap/phase-2)**
:::

| 核心驗收指標 | 門檻目標 | Apple M3 實測結果 | 狀態 |
| :--- | :--- | :--- | :---: |
| 7 項同步風控單次耗時 | `< 25–50 ns` / 零配置 | **平均 `6.13 ns`（`163.2 M/s`）、32 筆批次 P50 `5 ns` / P99.9 `7 ns`、`alloc = 0`** | ✅ |
| 1,000 萬筆對抗式風控 Fuzz | 0 筆違規穿透 | **放行 1,362,818 / 攔截 8,637,182 / 穿透 `0`** | ✅ |
| 1,000 cmd/s RCU 洪流下 T2T P99.9 劣化 | `< 5%` | **平均 `+0.27%`、單筆 P99.9 `84 → 84 ns`（`+0%`）**；16 tick 批次 P99.9 `57 → 65 ns`（每次發布約一輪跨核快取未命中，見報告） | ✅ |
| 10 萬次併發熱調參（TSan） | 0 Torn Reads | **`0` Torn Reads、`0` 版本倒退** | ✅ |
| `AsyncMmap` vs `StrictWal` 寫入延遲 | 量化取捨 | **`47.6 ns` vs P50 `17.5 µs`（約 370×）**；`StrictWal` 已送出單缺少耐久意圖 `0` 筆 | ✅ |
| 行情 Gap 補包（240 次丟包/亂序/大斷號） | 失效期新單 0、恢復後 100% 一致 | **失效期新單 `0`、189/189 次復原與真實簿 100% 一致** | ✅ |
| 1,000 次 `kill -9` 崩潰三方對帳（6 個關鍵點） | 0 重複新單、0 持倉/額度誤差 | **重複新單 `0`、持倉/現金/在途額度誤差 `0`**（孤兒 167、幽靈 167、漏成交 175） | ✅ |
| Warm Restart（1 萬在途單 + 100 萬 Journal 事件 + 對帳） | `< 200 ms` | **`59.5 ms`（`16.8 M events/s`）** | ✅ |
| Debug (ASan+UBSan) / TSan / Release | 0 warnings / 0 data races | **13/13 × 3 全綠，TSan `halt_on_error=1`** | ✅ |

---

## Phase 3：多源、多策略、多閘道與 HA {#phase-3}

::: tip 狀態：已完成 ✅（Apple M3 實測並合入 `main`）
已完成 A/B MoldUDP64 仲裁、跨程序 SHM 匯流排（Magic Ring 鏡像、`producer_epoch` 防半寫、SCHEMA_HASH 掛載檢查）、`llts_node` supervisor 與 10 個工作程序的 Stage 0–5 啟動與逐角色崩潰隔離、多策略預算 / 跨策略 STP / 單策略批撤、FIX 4.4 編解碼與 Session（重送、GapFill、序號持久化）+ SOR，以及 Primary / Hot-Standby epoch fencing。

👉 **[閱讀完整報告：Phase 3 實作規格與 Apple M3 實測學習筆記](/roadmap/phase-3)**
:::

| 核心驗收指標 | 門檻目標 | Apple M3 實測結果 | 狀態 |
| :--- | :--- | :--- | :---: |
| 單線 1% 丟包 A/B 仲裁 | 漏包 `< 0.01%` 或零缺口 | **零缺口**（121,726 訊息）；雙線獨立丟包時宣告遺失數 **恰等於** 雙線同時遺失數；每包 `20.8–21.9 ns` | ✅ |
| 跨程序 SHM Ring | 半寫不可見 | 120 輪 `kill -9` 抓到 76–120 個未提交半寫 frame，**消費端可見 0**；單向 64B P50 `42 ns`、256B P50 `83 ns`；256B 吞吐 `30–31 M/s` | ✅ |
| Supervisor Stage 0–5 + 逐程序崩潰 | 依序就緒、隔離、帳本一致 | 開機 `13–57 ms`，Stage 5 前 ARMED `0` 次；kill -9 每類程序 `2.5–10 ms` 重啟；core 崩潰 Session **不斷線**；quiesce 後 core 帳本 == 交易所淨成交、重複委託 `0` | ✅ |
| 殺死 1 策略 | 只批撤該策略 | 只批撤該策略、他策略持續成交、確認後重新 ARM；SIGSTOP 卡死 `~254 ms` 偵測（看門狗 250 ms）；**Phase 4 補量**：他策略 P99 預設模式 `+0.6% / −1.2%`，`--spin` `+84% / +50%` | ✅ / ⚠️ spin |
| FIX 4.4 | Fuzz 0 崩潰、序號可恢復 | **100 萬組** fuzz 0 崩潰；0.2% 遺失下 2 萬×2 訊息恰好一次；重啟續號；FIX 編碼 `43–47 ns` / 解碼 `84–87 ns`（OUCH `1.7 / 1.1 ns`） | ✅ |
| 100 次 HA Failover | `0` 雙主 | **重複 0、遺失 0、epoch 倒退 0**（50 SIGKILL + 50 SIGSTOP），閘道擋下舊 epoch 委託 21,603 筆；failover ≈ 心跳 timeout（2 ms → P50 `2.00 ms`） | ✅ |
| 節點 Tick-to-Trade（10 程序） | 量測 | 預設 P50 `~44 µs`（idle sleep 主導）；`--spin` P50 `2.1–2.5 µs`、P99 `0.6–1.5 ms`（macOS 無法綁核） | 📏 |
| 50 萬筆/s 開迴路 10 分鐘、1,000 次急停 P99 ≤ 1 ms | 0 未解釋遺失 / P99 ≤ 1 ms | **Phase 4 補量**：600 秒 305,433,002 筆（50.9 萬筆/s）**未解釋遺失 0**；1,000 次急停預設模式 **P99 `64.5 µs`**（`--spin` P99 `1.53 ms` ❌） | ✅ / ⚠️ spin |
| Debug (ASan+UBSan) / TSan / Release | 0 warnings / 0 data races | **19/19 × 3 全綠，TSan `halt_on_error=1`** | ✅ |

---

## Phase 4：OS 調優與 Kernel Bypass {#phase-4}

::: tip 狀態：已完成 ✅（macOS 可做的範圍；Linux 實機項目如實列為未做）
已完成開迴路壓測器（固定速率 / Poisson / Sparse Burst，以排程時間計延遲修正 Coordinated Omission，HDR 輸出）、補量 Phase 3 三個待量測項目、Sparse Burst 冷快取與 `dry_run` Cache Warming、4 個熱路徑微調的單變量 A/B（全部未過門檻並回退）、Kernel-bypass 零拷貝傳輸契約（C1–C6）與 POSIX / SHM / InMemory + ef_vi / DPDK / AF_XDP mock 後端。

👉 **[閱讀完整報告：Phase 4 實作規格與 Apple M3 實測學習筆記](/roadmap/phase-4)**
:::

| 核心驗收指標 | 門檻目標 | Apple M3 實測結果 | 狀態 |
| :--- | :--- | :--- | :---: |
| 開迴路壓測與 CO 修正 | 以排程時間計延遲 | 同一次執行 closed-loop P99 `501 ns` vs 開迴路 P99 `317 µs`（每 20 ms 卡 500 µs）；單核管線飽和約 `13.9 M frame/s` | ✅ |
| 50 萬筆/s 開迴路 10 分鐘 | 0 未解釋遺失 | **305,433,002 筆（50.9 萬筆/s），未解釋 `0`**；P50 `1.0 µs` / P99 `29.6 µs` / P99.9 `479 µs` / max `62 ms` | ✅ |
| 1,000 次急停 | P99 ≤ 1 ms | 預設 **P99 `64.5 µs`**、0 逾時；`--spin` P50 `0.9 µs` / P99 `1.53 ms` | ✅ / ⚠️ |
| 殺 1 策略他策略 P99 劣化 | ≤ 20% | 預設 `+0.6% / −1.2%`；`--spin` `+84% / +50%`（P50 不變） | ✅ / ⚠️ |
| Sparse Burst + `dry_run` | 首筆改善；P99.9/P50 < 2.5–3× | 首筆 P99 `11.1 → 2.0 µs`、P50 `2,815 → 501 ns`，`dry_run` `33 ns`；比值最佳 `11.8×`（持續熱參考也是 `12.9×`，受 41.67 ns tick 量化影響） | ⚠️ |
| 單變量 A/B 微調 | 最差 P99.9 −20% 或吞吐 +30% | prefetch `−4.2%`、branchless `+0.4%`、key SoA `+0.8%`、hints `−0.7%`：**0/4 通過、全部回退**，皆位元一致 | 📏 |
| 零拷貝傳輸契約 | 各後端一致 | 6 後端管線 SHA-256 相同；抽象成本 `2–12 ns`/包 vs POSIX loopback 單向 P50 `10 µs` | ✅ |
| Linux `AF_XDP` / DPDK / `ef_vi` `Lwire` | 降 60%+ / < 2 µs | **未做**（需 Linux 實體機與網卡）；契約、mock 與 API 對照表已就緒 | ⏳ |
| Debug (ASan+UBSan) / TSan / Release | 0 warnings / 0 data races | **24/24 × 3 全綠，TSan `halt_on_error=1`** | ✅ |

---

## Phase 5：軟硬體協同（HAL & Verilator RTL） {#phase-5}

::: tip 狀態：已完成 ✅（Verilator 週期精確模擬範圍；未合成、無實體 FPGA）
已完成 HAL 四通道契約（MMIO、Double-Bank 規則表、OUCH 訂單樣板、DMA 稽核環）、Rule Compiler（DSL → 位元格式、靜態校驗、反組譯，軟體解譯為黃金參考）、額度防雙花協定（硬分割、`one_shot` 自鎖、Freeze → Drain → Reconcile → Reclaim、Mold 序號歸屬）、三個後端（SwMock / ShmDevice 跨程序 `llts_node hw-sim` / Verilator RTL）與 4 模組 + top 的可合成 SystemVerilog Cut-Through RTL。

👉 **[閱讀完整報告：Phase 5 實作規格與 Apple M3 實測學習筆記](/roadmap/phase-5)**
:::

| 核心驗收指標 | 門檻目標 | Apple M3 實測結果 | 狀態 |
| :--- | :--- | :--- | :---: |
| RTL 與軟體參考模型 0 差異 | ≥ 100 萬組向量 | 1M 封包：golden = SwMock = ShmDevice(thread / process) = **Verilator RTL**，TX 與稽核 **SHA-256 逐位元相同**（tx 9,524 單、audits 120,513） | ✅ |
| 規則觸發核心延遲 | < 35–64 cycles | 首 RX byte → 首 TX byte **18 cycles**（min = max）；@250 MHz `72.0 ns`、@322.26 MHz `55.9 ns`（**頻率為假設**，未合成） | ✅ |
| 10 萬次軟硬體交叉壓測 | 0 超額、0 腦裂 | SwMock / SwMock+延遲 / Shm / **RTL** 各跑一輪（10 萬 / 10 萬 / 2 萬 / 10 萬步）：`OVER=0 DUP=0 DOUBLE=0`，峰值曝險 = 上限 100；負向對照：共用額度曝險 200、關掉序號歸屬 `DOUBLE=605` | ✅ |
| 斷心跳 5 ms 硬體看門狗鎖門 | 100% | SwMock 468/468、RTL 102/102 **恰在第 5000 tick 鎖門**，0 誤觸 | ✅ |
| Rule Compiler | round trip + 拒絕非法規則 | 300 個隨機程式 round trip 逐位元一致；25 個非法程式全數拒絕 | ✅ |
| 軟體後端延遲 | — | SwMock `13.9 ns/op`；ShmDevice posted `20.8 ns/op`、單筆往返 P50 `125 ns` / P99 `208 ns` | 📏 |
| Verilator 模擬速度 | — | Release 單執行緒 `8.1 M cycles/s`（約 `0.5 M packets/s`） | 📏 |
| RTL lint / Debug / TSan / Release | 0 warnings | `verilator --lint-only -Wall` **0 warning**；**29/29 × 3 全綠**，TSan `halt_on_error=1` | ✅ |

---

## Phase 6：微結構回測、混沌工程與延伸 {#phase-6}

::: tip 狀態：已完成 ✅（Apple M3 實測並合入 `main`）
已完成確定性微結構回測器（同一份 Phase 1 交易程式碼、三條可設定延遲路徑、L3 / L2 佇列位置模型與 FRONT / BACK / PRORATA 撤單假設、全可見交易所交叉驗證）、markout / 逆向選擇分析與 SVG 曲線工具、21 個生產災難混沌情境（注入方法 + 不變量 + 自動判定 + 一鍵摘要表），以及一個指令跑完 Phase 0–6 的回歸腳本。

👉 **[閱讀完整報告：Phase 6 實作規格與 Apple M3 實測學習筆記](/roadmap/phase-6)**｜**[全專案總結](/roadmap/summary)**
:::

| 核心驗收指標 | 門檻目標 | Apple M3 實測結果 | 狀態 |
| :--- | :--- | :--- | :---: |
| 回測與 Phase 1 閉環交叉驗證 | 零延遲 + 全可見必須一致 | MM 與 Taker **SHA-256 逐位元相同**（MM：374 筆成交、6,230 單） | ✅ |
| 確定性 | 同輸入 + 設定 → 同 SHA-256 | 重跑、每個 bench trial、回歸腳本兩次比對：**全部相同** | ✅ |
| 單核 L3 重播吞吐 | > 500 萬 events/s | 佇列回測 L3 **6.12 M events/s**、L2 6.17 M；全可見（真撮合）3.86 M | ✅ |
| Markout 成本 | 量測 | **58 ns / fill**（6 個 horizon + 分組） | 📏 |
| 延遲與佇列假設敏感度 | 呈現結論如何改變 | 做市 1 s markout：0 延遲 +0.61 → 100 µs −0.25 → 1 ms −0.87（L3）；改單互斥後，實測延遲下 L2 FRONT MTM +2,382、BACK −5,013 ticks；吃單對佇列假設不敏感 | ✅ |
| 15+ 混沌情境 | 100% 自動通過、零風控穿透 | **21/21**（Release / Debug(ASan+UBSan) / TSan），0 重複單、0 超限、0 無效資料下單、對帳一致；負向對照抓到 260 筆 | ✅ |
| 混沌套件總時間 | 量測 | Release **2.6 s** | 📏 |
| Debug (ASan+UBSan) / TSan / Release + RTL lint | 0 warnings / 0 data races | **31/31 × 3 全綠**，乾淨建置 0 warning，`verilator --lint-only -Wall` 0 warning | ✅ |
