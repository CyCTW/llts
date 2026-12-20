# 多程序拓撲、生命週期與崩潰隔離

在真實交易環境中，**「某個新上線的策略發生空指標解參考（SEGFAULT）或無窮迴圈，卻把整個風控引擎與交易所 TCP 連線一起拖垮」**是最不能接受的災難。為此，LLTS 的標準生產拓撲（Phase 3 起）採用 **1 個框架內建 `llts-supervisor` + 7 類專用工作程序**（外加測試用 `exchange-sim` 與 Phase 5 `llts-hw-sim`），透過作業系統記憶體空間隔離、最小權限原則與無系統呼叫共享記憶體看門狗，達成單點故障零擴散的韌性。

---

## 一、多程序拓撲總覽與職責權限邊界

```mermaid
flowchart TB
    OS["OS 層保底管理<br/>(macOS launchd / Linux systemd)"] -->|"守護與開機自啟"| SUP["llts-supervisor<br/>(boot_epoch / SHM 生命週期 / Readiness Gate / 心跳看門狗)"]

    subgraph INFRA["基礎設施與控制平面程序"]
        JRN["llts-journald<br/>(core WAL 落盤者)"]
        TEL["llts-telemetryd<br/>(T0–T5 HDR / PnL / 告警)"]
        CTRL["llts-ctrl<br/>(gRPC/CLI / 鑑權 / RCU / Kill Switch)"]
    end

    subgraph DATA["交易核心與閘道程序"]
        MD["llts-md-gw ×M<br/>(行情接收 / A/B 仲裁 / 轉標準事件)"]
        STRAT["llts-strategy ×N<br/>(純運算策略沙盒 — 無連網權限)"]
        CORE["llts-core ×帳戶風控域<br/>(Inline Risk / STP / OMS / SOR / 對帳)"]
        ORD["llts-ord-gw ×K<br/>(交易所 Session / OUCH / FIX 收發)"]
    end

    subgraph SIM["測試與硬體協同輔助程序"]
        EXSIM["exchange-sim<br/>(開發/壓測用 FIFO 交易所模擬器)"]
        HWSIM["llts-hw-sim<br/>(Phase 5 ShmDevice / Verilator RTL 裝置程序)"]
    end

    SUP -.->|"SHM heartbeat_tsc & 控制訊號"| INFRA
    SUP -.->|"SHM heartbeat_tsc & 控制訊號"| DATA

    EXSIM <-->|"Multicast / TCP"| MD
    EXSIM <-->|"Order Entry TCP"| ORD
    MD -->|"SHM SPMC Market Ring"| STRAT
    MD -.->|"自行記錄原始行情<br/>capture/market/"| MDCAP[("market capture")]
    STRAT -->|"SHM SPSC Intent Ring"| CORE
    CORE -->|"SHM SPSC Order Ring"| ORD
    ORD -->|"SHM SPSC ExecReport Ring"| CORE
    CORE -->|"SHM SPSC Strategy Fill Ring"| STRAT
    CORE -.->|"單一寫入者 WAL<br/>jtp ring (commit 後才釋放)"| JRN
    CORE -.->|"Probe Ring"| TEL
    CTRL -->|"SHM Command Ring / RCU"| CORE
    CTRL -->|"OOB Kill Gate"| ORD
    CORE <-->|"HAL SHM / DMA Audit"| HWSIM
```

若外部框架指定回報執行緒，可參考[訂單閘道的送單與回報執行緒](./gateway-callbacks)，瞭解兩種收送模式、跨執行緒排序與斷線處置。

### 1 + 7 類核心程序與 2 類輔助程序權限邊界表

| 程序名稱 | 數量模型 | 執行平面 | 核心職責 | 權限與網路邊界（最小權限原則） |
| :--- | :--- | :--- | :--- | :--- |
| **`llts-supervisor`** | 1 / 節點 | Control / Infra | 建立並初始化 SHM Segment 與 `boot_epoch`、依 Stage 0–5 編排啟動順序、執行無 syscall SHM 心跳看門狗、接管崩潰清理與自動撤單協調 | 僅具本地程序啟動/訊號權限與 SHM 管理權；**不觸碰任何交易邏輯與外部網路** |
| **`llts-journald`** | 1 / 節點 | Warm Path | **現況**：只消費 core 的私有 WAL ring（`jtp`），依序寫入 `capture-<epoch>/journal/` 的 `mmap` 分段，group commit（`msync` + `fsync`）成功後才前移 ring 讀指標；行情由 md-gw 自行記錄到 `capture-<epoch>/market/`。**規劃**：Snapshot、推送 Standby | 唯一擁有 core WAL 目錄寫入權的程序；變慢或停止時 core 依[反壓狀態機](/specs/journal-backpressure)降級為 `CANCEL_ONLY`，不會讓 core 自旋卡死 |
| **`llts-telemetryd`** | 1 / 節點 | Warm Path | 消費各程序 Probe Ring，計算 T0–T5 HDR Histogram 分位數、盤中未實現 PnL、OTR（Order-to-Trade Ratio）並輸出 Prometheus / Alert | 唯讀存取 SHM Probe Ring；僅開放內部監控匯出埠 |
| **`llts-ctrl`** | 1 / 節點 | Control Path | 提供操作員 gRPC/CLI 入口、身分鑑權與稽核日誌、參數驗證與 RCU 雙緩衝快照發布、HAL 規則編譯、手動與自動 Kill Switch 觸發 | 僅監聽內網管理介面；**無法繞過 Command Ring 規則直接偽造已通過風控的委託** |
| **`llts-md-gw`** | × M（依市場/頻道分片） | SW Hot Path | 接收交易所 Multicast A/B 行情封包、無分支序號去重仲裁、觸發 TCP 補包、將外部 ITCH/SBE 解碼為內部 64B/256B Canonical Event | 僅具行情網卡/Multicast 接收權限；**無下單憑證、無任何下單連線能力** |
| **`llts-ord-gw`** | × K（依交易所/Session 分片） | SW Hot Path | 維護交易所 OUCH/FIX Session 狀態、心跳、重連與序號持久化；將 `OrderIntent` 編碼上線、將回報轉為 `ExecutionReport`；承載最後一道出口 Kill Gate | 唯一持有交易所下單帳號憑證與 Order Entry TCP 連線的程序；**不做策略判斷，僅服從 `llts-core` 與 OOB Kill Gate** |
| **`llts-core`** | × 帳戶風控域（Account Shard） | SW Hot Path | 系統帳務唯一權威：執行 Tier 1 同步 Pre-trade 風控、跨策略 STP、表驅動 OMS、多閘道 SOR 路由、三方對帳、以及硬體 HAL 額度帳本 | **無直接對外網路連線**（所有外網均經由 `md-gw`/`ord-gw`）；對本風控域帳本具 Single-Writer 權限 |
| **`llts-strategy`** | × N（依策略或低相關群組隔離） | SW Hot Path | 維護自身所需標的之本地 `BookView` / L3 簿、執行 Alpha/做市邏輯、輸出 `OrderIntent` 至專屬 SPSC Ring | **最嚴格沙盒：零網路權限（no sockets）、零磁碟寫入權限、零交易所憑證**；僅能讀行情 Ring 與寫專屬 Intent Ring |
| **`exchange-sim`** *(輔助)* | 測試用 | Test Harness | 獨立程序高擬真 FIFO 撮合引擎，支援 ITCH/OUCH 二進位協定、人工延遲/亂序/丟包與故障注入 | 僅存在於開發、CI 與壓測環境 |
| **`llts-hw-sim`** *(輔助)* | Phase 5+ | HW Sim Plane | 實作 HAL `ShmDevice` 旁聽比對或掛載 Verilator SystemVerilog RTL 週期精確硬體模擬引擎 | 透過標準 HAL 4 通道 SHM 介面與 `llts-core`、`llts-md-gw`、`llts-ord-gw` 銜接 |

---

## 二、為何採用「`llts-supervisor` + OS（`launchd`/`systemd`）」兩層管理？

許多初學者會問：「既然 Linux 有 `systemd`、macOS 有 `launchd`，為何還需要自建一層 `llts-supervisor`？」答案在於 **OS 級行程管理員不懂交易安全狀態機與微秒級共享記憶體語意**：

| 責任構面 | OS 層（`launchd` / `systemd`）負責 | 框架內建 `llts-supervisor` 負責 |
| :--- | :--- | :--- |
| **定位** | 機器級保底守護（只管 `llts-supervisor` 本身活著、設 ulimit / CPU affinity 初始權限、開機自啟） | 交易域編排者（懂 SHM、懂啟動閘門、懂崩潰撤單、懂 `TRADING = LOCKED/ARMED` 語意） |
| **共享記憶體生命週期** | 不了解 SHM 內部 Ring 結構，無法避免殘留舊檔或舊程序誤寫 | 啟動時原子遞增全域 **`boot_epoch`**，建立帶有 `boot_epoch` 標頭的全新 SHM Segment，杜絕跨重啟的殭屍映射 |
| **心跳偵測開銷** | `sd_notify` / socket ping 涉及 `syscall` 與核心排程，嚴禁出現在 SW Hot Path | **零 syscall SHM 心跳看門狗**：各工作程序只需在每輪 Spin-Poll 中寫入一條原子放鬆語意指令 `heartbeat_tsc.store(rdtsc(), std::memory_order_relaxed)`；`supervisor` 以獨立執行緒輪詢該 cache line，超時立即判定凍結（Hung） |
| **就緒閘門（Readiness Gate）** | 只能判斷「行程啟動成功」或「Port 監聽中」 | 嚴格控制 **Stage 0 → Stage 5** 狀態轉移：未完成 Journal 重播、交易所連線登入與三方對帳清零 `Unknown` 單前，**硬性鎖死所有下單出口** |
| **跨程序保護動作** | 某程序崩潰只會單純重啟它，不會通知 `core` 撤單 | 偵測到 `llts-strategy-3` 崩潰或心跳超時，**毫秒內先通知 `llts-core` 批撤該策略全數在途委託**，再決定隔離或冷啟重拉 |

::: tip 零 syscall 看門狗如何防範「活死鎖（Livelock）」？
相較於單靠 `SIGCHLD` 只能抓到行程退出，SHM `heartbeat_tsc` 看門狗還能立刻抓到**程序沒掛、但陷入無窮迴圈或記憶體抖動卡死**的異常狀態（例如單策略進入異常迴圈超過 5 ms 未更新 `heartbeat_tsc`）。`llts-supervisor` 會直接發出隔離事件給 `llts-core` 撤單，並對卡死程序送出 `SIGABRT` 產生 Core Dump 以利事後剖析。
:::

---

## 三、Stage 0 → Stage 5 六階段啟動順序與就緒閘門

LLTS 啟動遵循 **Fail-Safe Default（預設安全鎖定）** 原則：在整個啟動流程結束前，系統交易狀態預設為 **`TRADING = LOCKED`**（行情可收、簿可建、對帳可跑、撤單可走，但**一切開倉新單硬性拒絕**）。

```mermaid
stateDiagram-v2
    [*] --> Stage0: "llts-supervisor 啟動"
    Stage0: "Stage 0: SHM & Boot Epoch 初始化"
    Stage1: "Stage 1: 基礎設施就緒 (journald / telemetryd / ctrl)"
    Stage2: "Stage 2: 帳務核心冷重播 (llts-core Journal + Snapshot)"
    Stage3: "Stage 3: 外部閘道連線 (md-gw 補包 + ord-gw 登入)"
    Stage4: "Stage 4: 三方對帳閘門 (Local / Exchange / DropCopy)"
    Stage5: "Stage 5: 策略上線 & ARM_TRADING"

    Stage0 --> Stage1: "boot_epoch 遞增 & SHM 預觸碰完成"
    Stage1 --> Stage2: "journald / telemetryd / ctrl READY"
    Stage2 --> Stage3: "core 本地帳本重播完成 (TRADING=LOCKED)"
    Stage3 --> Stage4: "md-gw Book 同步 & ord-gw Session Logged-In"
    Stage4 --> Stage5: "Unknown 委託數 == 0 & 孤兒單處理完畢"
    Stage5 --> [*]: "人工/自動簽核 ARM_TRADING 解鎖"
```

### 六階段詳細檢查清單與閘門條件

| 階段 | 啟動元件 | 系統交易狀態 | 執行動作 | 晉級下一階段之硬性閘門（Readiness Gate） |
| :--- | :--- | :--- | :--- | :--- |
| **Stage 0**<br>共享記憶體初始化 | `llts-supervisor` | `LOCKED` | 原子遞增 `boot_epoch`；建立並 `mmap` 所有 SHM Ring 與控制區；預觸碰所有頁面（Pre-fault）以消除開盤後 Page Fault；寫入各 Ring 初始 `producer_epoch = 1` 與 `SCHEMA_HASH`。 | SHM 區段權限、`SCHEMA_HASH` 與容量驗證 100% 通過。 |
| **Stage 1**<br>基礎設施就緒 | `llts-journald`<br>`llts-telemetryd`<br>`llts-ctrl` | `LOCKED` | 落盤服務開啟最新分段檔並檢查尾端 CRC；遙測啟動探針消費與告警通道；控制面載入簽署過的風控參數與商品主檔。 | 三個基礎設施程序皆回報 `STATE_READY` 且開始更新 `heartbeat_tsc`。 |
| **Stage 2**<br>核心重播恢復 | `llts-core` | `LOCKED` | **現況**：每次冷啟動建立新的 capture，冷啟動時 core 無歷史可還原；core 崩潰後的替換 core 以「已持久化的 WAL 前綴 + ring 中尚未持久化的 frame」還原委託、回報、對帳修正與策略狀態（不重送任何意圖），前綴不完整或含 GAP 則以空狀態啟動並鎖存 fault。**規劃**：Snapshot、跨 boot 承接、PnL。 | 前綴序號連續且每筆可解碼；之後由 Stage 4 對帳收斂。 |
| **Stage 3**<br>閘道上線與建簿 | `llts-md-gw ×M`<br>`llts-ord-gw ×K` | `LOCKED` | `md-gw` 訂閱 Multicast A/B 並完成 Snapshot + Incremental 無縫補包，確保標的委託簿完整；`ord-gw` 建立交易所 TCP Session、完成 Logon 與序號同步（`ResendRequest`）。 | 所有必要標的之 `md-gw` 標記 `BOOK_SYNCED`；所有必要 `ord-gw` 標記 `SESSION_ACTIVE` 且出口 Kill Gate 處於 `CANCEL_ONLY`。 |
| **Stage 4**<br>三方對帳清零 | `llts-core` + `ord-gw` | `LOCKED` *(僅允許對帳撤單)* | 向交易所查詢當前掛單列表（Open Orders / Drop Copy），執行**本地 vs 交易所 vs Drop Copy 三方對帳**。自動回補漏收的成交回報；對「交易所有但本地無記錄的孤兒單（Orphan Order）」依政策自動撤單或鎖倉報警。 | **`unknown_order_count == 0`**、所有帳戶部位與保證金誤差為 0、且無未解決之對帳差異。 |
| **Stage 5**<br>策略就緒與解鎖 | `llts-strategy ×N`<br>`llts-ctrl` | `LOCKED` → **`ARMED`** | 啟動各策略程序、訂閱熱委託簿與自身歷史持倉視圖、完成策略內部預熱（Cache Warming / 指標預熱）。最後由 `llts-ctrl`（或自動開盤條件）送出帶冪等鍵與版本號的 `ARM_TRADING` 指令，解除 `core` 與 `ord-gw` 的新單鎖定。 | 所有啟用策略 `STATE_READY`、硬體看門狗（若啟用）同步完成，且 `ARM_TRADING` 寫入 `ControlAppliedEvent` 落盤。 |

---

## 四、單一程序崩潰影響與重啟隔離矩陣

「系統會不會崩潰」不是假設題，而是必考題。以下矩陣明確規定 **8 類程序各自發生 `SIGKILL` / `SEGFAULT` / 心跳凍結時** 的即時保護反應、影響範圍與安全恢復程序：

| 崩潰程序 | 即時保護動作（毫秒級自動處置） | 對其他程序的影響 | 重啟與恢復策略 |
| :--- | :--- | :--- | :--- |
| **1. 單一 `llts-strategy` 崩潰** | `llts-supervisor` 偵測退出或 `heartbeat_tsc` 超時，立即通知 `llts-core`：<br>① 停用該策略的 Intent Ring 消費並標記 `STRATEGY_FAULTED`<br>② **立即自動批次撤銷該策略所有在途未結委託（Mass Cancel）**<br>③ 保留其已成交部位於風控總帳，鎖定其開倉權限 | **其他策略完全零中斷**；`llts-core`、`md-gw`、`ord-gw` 正常持續交易 | 產出 Core Dump 告警；可選擇隔離該策略或經人工確認後以遞增 `producer_epoch` 單獨冷啟，不需重啟核心 |
| **2. `llts-core` 崩潰** | `llts-supervisor` 偵測後 **立刻透過 OOB 路徑鎖定所有 `llts-ord-gw` 禁止新單（切換為 `CANCEL_ONLY`）**；**保留所有 `ord-gw` 與交易所的現有 TCP Session 不斷線**，同時通知所有 `llts-strategy` 進入 `CORE_UNAVAILABLE` 靜默態 | 新單全面凍結（安全優先）；行情 `md-gw` 與交易所連線保持存活，免去重新建連與觸發誤報 | 自動拉起新 `llts-core`，執行 Stage 2（重播 Journal）→ Stage 4（直接利用活著的 `ord-gw` 進行秒級三方對帳）→ 清零 Unknown 後再由操作員或策略重新 `ARM` |
| **3. 單一 `llts-ord-gw` 崩潰** | `llts-core` 偵測該閘道斷連或超時，**立即將所有經由該閘道尚未確認終態的委託標記為 `Unknown`**，**嚴禁釋放其風控額度、嚴禁自動路由至其他閘道重送**；若交易所啟用 Cancel-on-Disconnect（COD），靜待交易所撤單與重連對帳 | 僅影響歸屬於該交易所/Session 的標的；其他獨立交易所的 `ord-gw` 與策略可繼續運行（或依跨市策略規則自動降級） | `supervisor` 重啟該 `ord-gw` 並重連 Logon；強制觸發對該閘道的單點三方對帳，待所有 `Unknown` 單確認終態後才解鎖該閘道新單 |
| **4. 單一 `llts-md-gw` 崩潰** | 該頻道 Ring 停止前進；`llts-core` 與策略偵測行情心跳超時，將受影響標的標記為 **`FLAG_STALE`**，自動阻擋依賴該過期行情的新開倉委託（仍允許平倉／撤單保護） | 未依賴該行情頻道的標的與策略不受影響 | `supervisor` 重啟 `md-gw` 並走 Snapshot + Incremental 完整重建委託簿，待 `BOOK_SYNCED` 後解除 `FLAG_STALE` |
| **5. `llts-journald` 崩潰 / 停止 / 變慢** | **現況**：core 對 WAL ring 只嘗試一次、絕不自旋；`journal_lag` ≥ 50 % 告警，≥ 75 % 或 journald 心跳停止 ≥ 500 ms（且有待寫紀錄）時由 **core 自己**鎖存 `CANCEL_ONLY`：記錄並執行 `CANCEL_ALL`、停止讀行情、拒絕 NEW，撤單與回報照常；ord-gw 出口閘門同時檢查此鎖存。ring 真的滿了則寫入 `GAP` 並鎖存 fault | 降級期間只有撤單與回報；耗盡時有明確缺口標記，不覆寫、不靜默丟棄 | 心跳停止 2 s 由看門狗 SIGKILL 並重啟；新 journald 修補尾端、逐位元組比對「已附加未釋放」的重疊紀錄後續寫。lag 歸零後 core 重新對帳，確認雙方無在途單且部位一致才接受**屏障之後**的 `ARM_TRADING`；GAP 不在程序內恢復。詳見[核心 WAL 反壓與混合 Journaling](/specs/journal-backpressure) |
| **6. `llts-telemetryd` 崩潰** | 探針寫入端採 Non-blocking drop-on-full 策略，完全不影響任何交易路徑；`supervisor` 發出營運告警並重啟 | **對交易快路徑 100% 零影響** | 直接無狀態重啟 `telemetryd`，重置本地視窗指標並重新掛載 Probe Ring |
| **7. `llts-ctrl` 崩潰** | 既有的 RCU 參數快照與正在運行的策略維持最後一個有效版本繼續運作；硬體與 `ord-gw` 的獨立 OOB Kill Switch（例如 CLI 直寫 SHM Kill Flag）依然可用 | **對交易快路徑 100% 零影響**；僅暫時無法下發新的調參指令 | 無狀態重啟 `llts-ctrl`，重新讀取已持久化之最新參數版本號與稽核序號 |
| **8. `llts-supervisor` 崩潰** | OS 層（`launchd` / `systemd`）偵測 `supervisor` 異常退出並立即拉起；新啟動的 `supervisor` 透過讀取現存 SHM 標頭的 `boot_epoch` 與 PID 檔案，採 **Attach（接管）模式**而非重建 SHM，避免誤殺仍在正常撮合的工作程序 | 工作程序在短暫數百毫秒內維持正常運作（若 `supervisor` 失去回應超過安全門檻，各程序可依策略設定自行進入保護態） | OS 自動重啟 `supervisor` 並以 Attach 模式重新恢復心跳監看與就緒狀態表 |

---

## 五、SHM Ring `producer_epoch` 防半寫損壞機制

多程序共享記憶體有一個極易被忽略的致命邊界條件：**如果某個寫入者程序（例如 `llts-strategy` 或 `llts-md-gw`）剛好在「把 64B 事件寫到一半（前 32B 已寫入，後 32B 未寫入）」時被 `SIGKILL` 殺死，會發生什麼事？**

LLTS 透過「**兩階段提交游標 + `producer_epoch` 代數校驗 + 狀態機隔離**」徹底根治半寫損壞（Torn Write Corruption）：

```text
SHM SPSC Ring Control Header (各欄位皆 alignas(128) 防偽共享)
┌─────────────────────────────────────────────────────────────────────────┐
│ Cache Line 0 (Immutable Metadata, 128B)                                 │
│   magic (8B) | schema_hash (8B) | boot_epoch (8B) | capacity_mask (8B)  │
├─────────────────────────────────────────────────────────────────────────┤
│ Cache Line 1 (Producer-Owned, 128B)                                     │
│   write_idx (atomic<uint64_t>)  <-- 僅在完整寫入 64B/256B 後 release 提交 │
│   producer_epoch (atomic<uint64_t>)                                     │
│   producer_state (atomic<uint32_t>: RUNNING / DRAINING / FAULTED)       │
│   heartbeat_tsc (atomic<uint64_t>)                                      │
├─────────────────────────────────────────────────────────────────────────┤
│ Cache Line 2 (Consumer-Owned, 128B)                                     │
│   read_idx (atomic<uint64_t>)                                           │
│   ack_epoch (atomic<uint64_t>)                                          │
└─────────────────────────────────────────────────────────────────────────┘
```

### 防半寫三大保證

1. **先寫 Payload，最後單次 `release` 提交 `write_idx`**：
   - 生產者永遠只在 `slots[write_idx & mask]`（尚未對消費者可見的槽位）填入資料，填寫完畢後才執行 `write_idx.store(next_idx, std::memory_order_release)`。
   - 因此即使生產者在寫入 `slots[write_idx & mask]` 寫到一半時遭 `SIGKILL` 斷電，`write_idx` 根本還沒前進，**消費者永遠不會讀到半寫入的髒資料**。
2. **崩潰隔離與 `producer_epoch` 遞增**：
   - 當 `llts-supervisor` 偵測該生產者死亡後，先將 `producer_state` 置為 `FAULTED`，並通知消費者完成既有的有效槽位消化（`read_idx == write_idx`）。
   - 在拉起新的生產者程序之前，`supervisor` 會將殘留未提交的槽位區段清零（確保不殘留舊位元），將 `producer_epoch` 原子遞增（`epoch + 1`），並重設游標或要求消費者確認 `ack_epoch == producer_epoch` 後，才允許新生產者進入 `RUNNING` 寫入。
3. **跨重啟防殭屍寫入（Zombie Writer Defense）**：
   - 每個新事件或批次控制資訊皆隱含所屬 `boot_epoch` 與 `producer_epoch`。即便極端情況下出現延遲甦醒的舊進程，其在重新檢查 `producer_epoch` 或被 `supervisor` 透過 OS `kill(old_pid, SIGKILL)` + `waitpid` 確認徹底回收前，絕無可能與新生產者同時寫入同一條 Ring。

---

## 下一步閱讀

掌握多程序隔離與生命週期閘門後，下一章將深入貫穿整個系統血脈的資料契約：[內部通用二進位訊息格式規格](/specs/canonical-protocol)。
