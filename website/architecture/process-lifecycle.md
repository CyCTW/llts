# 多程序拓撲、生命週期與崩潰隔離

在真實交易環境中，**「某個新上線的策略發生空指標解參考（SEGFAULT）或無窮迴圈，卻把整個風控引擎與交易所 TCP 連線一起拖垮」**是最不能接受的災難。為此，LLTS 的標準生產拓撲（Phase 3 起）採用 **1 個框架內建 `llts-supervisor` + 7 類專用工作程序**（外加測試用 `exchange-sim` 與受 supervisor 管理的硬體模擬裝置 `llts-hw-sim`），透過作業系統記憶體空間隔離、最小權限原則與無系統呼叫共享記憶體看門狗，達成單點故障零擴散的韌性。

---

## 一、多程序拓撲總覽與職責權限邊界

```mermaid
flowchart TB
    OS["OS 層保底管理<br/>(macOS launchd / Linux systemd)"] -->|"守護與開機自啟"| SUP["llts-supervisor<br/>(boot_epoch / SHM 生命週期 / Readiness Gate / 心跳看門狗)"]

    subgraph INFRA["基礎設施與控制平面程序"]
        JRN["llts-journald<br/>(core WAL 落盤者)"]
        TEL["llts-telemetryd<br/>(延遲與速率統計快照)"]
        CTRL["llts-ctrl<br/>(本地 CLI / ARM 授權 / Kill Switch)"]
    end

    subgraph DATA["交易核心與閘道程序"]
        MD["llts-md-gw ×M<br/>(行情接收 / A/B 仲裁 / 轉標準事件)"]
        STRAT["llts-strategy ×N<br/>(純運算策略沙盒 — 無連網權限)"]
        CORE["llts-core ×帳戶風控域<br/>(Inline Risk / STP / OMS / SOR / 對帳)"]
        STBY["llts-core 熱備<br/>(快照 + WAL + 複寫；新 epoch 接手)"]
        ORD["llts-ord-gw ×K<br/>(交易所 Session / OUCH / FIX 收發)"]
    end

    subgraph SIM["測試與硬體協同輔助程序"]
        EXSIM["exchange-sim<br/>(開發/壓測用 FIFO 交易所模擬器)"]
        HWSIM["llts-hw-sim<br/>(slot 11，HalDeviceModel 硬體快路徑)"]
    end

    SUP -.->|"SHM heartbeat_tsc & 控制訊號"| INFRA
    SUP -.->|"SHM heartbeat_tsc & 控制訊號"| DATA

    EXSIM <-->|"SHM BytePipe (模擬 Multicast A/B)"| MD
    EXSIM <-->|"SHM BytePipe (模擬 OUCH / FIX)"| ORD
    MD -->|"SHM SPMC Market Ring"| STRAT
    MD -->|"SHM SPMC Market Ring"| CORE
    MD -.->|"自行記錄原始行情<br/>capture/market/"| MDCAP[("market capture")]
    STRAT -->|"SHM SPSC Intent Ring"| CORE
    CORE -->|"SHM SPSC Order Ring"| ORD
    ORD -->|"SHM SPSC ExecReport Ring"| CORE
    CORE -->|"SHM SPSC Strategy Fill Ring"| STRAT
    CORE -.->|"單一寫入者 WAL<br/>jtp ring (commit 後才釋放)"| JRN
    JRN -.->|"複寫 rpl ring<br/>(durable frame)"| STBY
    STBY -.->|"fencing epoch CAS<br/>+ 同主機 STONITH"| CORE
    CORE -.->|"NodeControl 計數器"| TEL
    CTRL -->|"SHM Command Ring (cc)"| CORE
    SUP -->|"獨立 sticky oob_kill"| ORD
```

若外部框架指定回報執行緒，可參考[訂單閘道的送單與回報執行緒](./gateway-callbacks)，瞭解兩種收送模式、跨執行緒排序與斷線處置。

### 目前參考實作規模（`llts_node`）

目前單機參考實作將 supervisor 與全部工作角色編譯為同一支執行檔 `llts_node`（以子命令區分角色），預設拓撲為 **1 個 supervisor + 11 個工作程序**（含熱備 core，組 C 決議 5；單商品 MVP，`kInstrument = 1`）：

| 角色 | 參考實作數量 | 啟動階段 | 現況說明 |
| :--- | :---: | :---: | :--- |
| `llts-supervisor` | 1 | Stage 0 | 主程序，管理 SHM、Stage 0–5 與心跳看門狗；supervisor 崩潰時整個節點依序安全停機（組 C 決議 4，**不做 Attach 接管**）；OS `launchd`/`systemd` 單元列為 Linux 階段 |
| `llts-journald` | 1 | Stage 1 | 消費 `core` 私有 WAL ring（`jtp`），group commit 後才釋放槽位，並把剛持久化的 frame 複寫給熱備 core（`rpl0`/`rpl1`）；行情由 `md-gw` 自行記錄至 `capture-<epoch>/market/`（詳見[核心 WAL 反壓與混合 Journaling](/specs/journal-backpressure)） |
| `llts-telemetryd` | 1 | Stage 1 | 每 200 ms 讀取 `md-gw` 行情延遲與兩個 `ord-gw` 的 T2T 統計，計算下單／行情速率，以 seqlock 發布遙測快照（`llts_node ctl <tag> stats` 讀取）並寫入 `telemetry.log`（組 C 決策 7）。Prometheus 匯出、Probe Ring 與 T0–T5 `TraceSpan` **延後至 Linux 階段** |
| `llts-ctrl` | 1 | Stage 1 | 唯一持有 per-boot ARM token 的程序：把 supervisor 的 `arm_request` 與本地 CLI（`llts_node ctl`）的操作指令簽署後經 `cc` ring 送入 core（組 C 決策 7）。RBAC、gRPC 遠端介面、RCU 與 HAL 規則編譯接入**延後至 Linux 階段** |
| `exchange-sim` | 1 | Stage 1 | 測試用模擬交易所（OUCH + FIX 雙場與 A/B 行情產生器），隨 Stage 1 一併啟動 |
| `llts-core` | 1 主 + 1 熱備 | Stage 2（熱備於 Stage 2 後啟動，Stage 5 上膛前須就緒） | 單一帳戶風控域（`MultiStrategyCore` + `InlinePreTradeRisk` Tier 1 閘門 + SOR + 三方對帳與 drop copy）；熱備以快照 + WAL + journald 複寫保持同步，主 core 心跳停止 500 ms 後以新 fencing epoch 接手（SUP-04，組 C 決議 5） |
| `llts-md-gw` | 1 | Stage 3 | A/B 仲裁、Gap 補包、L3 建簿、發布 256B `MarketBook5Snapshot`；補包／無效簿期間主動發出 `FLAG_STALE` |
| `llts-ord-gw` | 2（OUCH / FIX） | Stage 3 | 維護持久化 SHM `GwOrderView`（表滿拒單絕不送出未追蹤委託）與獨立 `exit_gate_open() = ARMED && !oob_kill` 出口閘門 |
| `llts-strategy` | 2 | Stage 5 | 以 `PROT_READ` 映射 `NodeControl`（僅自身 16 KiB `ProcSlot` 頁可寫，防錯寫安全閘門）；OS 層沙盒列為 Linux 階段待辦 |
| `llts-hw-sim` | 1 | Stage 1 | supervisor 槽位 11，執行 `HalDeviceModel`；經 `hwc`/`hwm`/`hwt`/`hwa` 與 core、exchange-sim 銜接（組 C 決策 6）。`llts_node hw-sim <prefix>` 仍可獨立啟動供 Phase 5 `ShmDevice` 測試 |

### 1 + 7 類核心程序與 2 類輔助程序權限邊界表

| 程序名稱 | 目標數量模型（現況） | 執行平面 | 核心職責與實作現況 | 權限與網路邊界（最小權限原則） |
| :--- | :--- | :--- | :--- | :--- |
| **`llts-supervisor`** | 1 / 節點 | Control / Infra | 建立並初始化 SHM Segment 與持久化 `boot_epoch`、依 Stage 0–5 編排啟動順序、執行主迴圈零 syscall 心跳看門狗、維護自身 `supervisor_heartbeat_ns`、接管崩潰清理與自動撤單協調 | 僅具本地程序啟動/訊號權限與 SHM 管理權；獨立掌控 `oob_kill` 與 per-boot ARM token（僅透過環境變數交給 `core` 與 `ctrl`） |
| **`llts-journald`** | 1 / 節點 | Warm Path | 消費 core 的私有 WAL ring（`jtp`），依序寫入 `capture-<epoch>/journal/` 的 `mmap` 分段，group commit（`msync` + `fsync`）成功後才前移 ring 讀指標；公布 `journal_durable` 後，把剛持久化的 frame 推給非主 core 的複寫 ring（不阻塞，滿了就丟棄並計數，熱備從磁碟補讀）。行情由 md-gw 自行記錄到 `capture-<epoch>/market/`。core 狀態快照由熱備 core 寫入 `capture-<epoch>/snapshot/` | 唯一擁有 core WAL 目錄寫入權的程序；變慢或停止時 core 依[反壓狀態機](/specs/journal-backpressure)降級為 `CANCEL_ONLY`，不會讓 core 自旋卡死 |
| **`llts-telemetryd`** | 1 / 節點 | Warm Path | 讀取 `md-gw`/`ord-gw` 以 HDR 直方圖彙整寫回的延遲統計（行情 count/P50/P99/P99.9/max、各 venue T2T P50/P99/P99.9），發布遙測快照並寫 `telemetry.log`；Prometheus、Probe Ring 與 `TraceSpan` 延後至 Linux 階段 | 唯讀檢視統計，只寫 `tel_*` 快照欄位與本地日誌；崩潰時無狀態重啟 |
| **`llts-ctrl`** | 1 / 節點 | Control Path | 將 `arm_request` 與 CLI 信箱中的 ARM / DISARM / KILL_SWITCH / RECONCILE 指令轉為帶 per-boot 授權 token、操作員 ID 與遞增 `command_id` 的 `ControlCommand` 送入 `cc` ring；操作員 DISARM／全域急停後設 `operator_hold`，丟棄自動重新武裝請求直到操作員再次 ARM | 持有 per-boot ARM token；所有指令皆須通過 `core` 的 `CoreArmAuthority` 驗證與去重 |
| **`llts-md-gw`** | × M（現況 1） | SW Hot Path | 接收 A/B 行情（單機以 SHM BytePipe 模擬）、A/B 仲裁、Gap 補包、L3 建簿、自行記錄原始輸入至 `capture-<epoch>/market/` 並發布 256B `MarketBook5Snapshot`；無效簿期間定期發布 `FLAG_STALE` 快照 | 無下單憑證與下單連線能力；ARM 後開啟 `AllocationGuard`（0 動態配置） |
| **`llts-ord-gw`** | × K（現況 2：OUCH + FIX） | SW Hot Path | 維護 OUCH/FIX Session 與 SHM `GwOrderView`；表滿時拒絕新單不送線（GW-02）；決策超過 20 ms 的新單與改單不送（[訂單年齡上限](/specs/core-modules#order-age)）；出口閘門同時驗證 `ARMED && !oob_kill && !journal_cancel_only && !journal_fault`（RSK-06） | 唯一持有交易所連線的程序；ARM 後開啟 `AllocationGuard`（0 動態配置） |
| **`llts-core`** | × 帳戶風控域（現況 1） | SW Hot Path | 執行 Tier 1 同步風控（`InlinePreTradeRisk` 含 collar、行情時效、多層 kill、`hw_reserved`）＋策略預算與跨策略 STP、OMS（含 `UNKNOWN` 狀態）、跨場 SOR、三方對帳（core × 閘道視圖 × 交易所 Open Orders，並消費交易所 drop copy）、有界 WAL 記錄與 `CANCEL_ONLY` 反壓降級 | 無直接外網連線；ARM 經 `CoreArmAuthority` 授權與版本去重；無法清除獨立 sticky `oob_kill`；ARM 後開啟 `AllocationGuard`（0 動態配置） |
| **`llts-strategy`** | × N（現況 2） | SW Hot Path | 讀取 SPMC 行情快照、產生報價與撤單並寫入專屬 SPSC Intent Ring | 以 `PROT_READ` 映射 `NodeControl`（僅自身 16 KiB `ProcSlot` 頁可寫），寫入 `trading_state`/`oob_kill`/`arm_request` 會立即觸發記憶體保護錯誤；零對外連線；ARM 後開啟 `AllocationGuard`（OS 層 seccomp/sandbox 列 Linux 待辦） |
| **`exchange-sim`** *(輔助)* | 測試用（Stage 1 啟動） | Test Harness | 獨立程序 FIFO 撮合引擎，提供模擬 A/B ITCH 行情與 OUCH/FIX 雙場撮合 | 僅存在於開發、CI 與壓測環境 |
| **`llts-hw-sim`** *(輔助)* | 1 / 節點 | HW Sim Plane | supervisor 受管的硬體快路徑裝置（`HalDeviceModel`，RTL 選配）：接收 core MMIO、行情 tap，觸發時先推稽核再送 TX 框；崩潰時 core 鎖住硬體額度並於新裝置世代重新同步 | 只能透過 `hwc`/`hwm`/`hwt`/`hwa` SHM 介面動作；額度與 Kill 權限完全由 core 授予 |

`llts_node` 的每個策略槽位執行編譯期註冊表中的一個項目（`--strategy <sid>=<name>`，預設 `demo` 為原本的示範策略）；回測過的 `StrategyConcept` 策略不需修改即可放上節點，意圖環與 fill ring 的格式見[節點策略程序與意圖環格式](/architecture/node-strategies)。

---

### 操作員 CLI 與遙測（組 C 決策 7）

`llts_node ctl <tag> <verb>` 是本地操作員介面。它直接掛上節點的 `NodeControl` 共享記憶體；能否操作只取決於執行節點的使用者的 SHM 權限（**RBAC 延後至 Linux 階段**）。

| 指令 | 路徑 | 說明 |
| :--- | :--- | :--- |
| `status` | 唯讀 | 階段、`TRADING`、`oob_kill`、`operator_hold`、ARM 次數／拒絕遮罩、journal、core 部位、硬體快路徑與各槽位 pid／狀態／重啟次數；有設[訊息上限](/specs/core-modules#message-limits)時，另有一行顯示未送出的撤單數與預計送完的時間；被停用的策略各有一行，列出原因與剩餘掛單數 |
| `stats` | 唯讀 | telemetryd 遙測快照：行情延遲、各 venue T2T、下單／行情速率、journal lag 與快照年齡 |
| `arm` / `disarm` | CLI 信箱 → ctrl → `cc` → core | 全域 ARM 經 `CoreArmAuthority` 完整檢核；`arm --strategy N` 為策略層 ARM，也是解除該策略急停（虧損上限、連續拒單熔斷）的唯一方法 |
| `kill --strategy N` | 同上 | 停用一個策略：不再送新單，並[撤掉它的所有掛單](/specs/core-modules#strategy-stop)。指令等到掛單歸零（它有硬體規則時也等額度收回）才以 0 結束；時間到了還沒清完就顯示 `NOT DONE` 與剩餘數量，以 6 結束，節點會繼續撤。同一程序的其他成員不受影響 |
| `kill` / `kill --instrument N` | 同上 | 全域或單一商品停止送新單。**已掛出的單仍在場上，仍可能成交**；要撤掉全部掛單請用 `estop` |
| `restore` | 同上 | 解除上面三種 `kill`（範圍參數相同），需授權 |
| `reconcile OUCH\|FIX` | 同上 | 對該 venue 發起三方對帳（也可寫 0 或 1） |
| `estop` | `oob_kill` + CLI 信箱 → ctrl → core | 急停（組 C 決策 8，混沌 S14N）：先立 OOB kill 關閉所有出口閘門，再經 ctrl 送 `CANCEL_ALL`，core 解除武裝並撤銷所有在場單；恢復需 `oob-reset` 再 `arm` |
| `accept-diff OUCH\|FIX N` | CLI 信箱 → ctrl → core | 確認部位差額（`UPDATE_PARAM`），見[部位差額與人工確認](/specs/journal-backpressure#position-diff) |
| `reset-seq FIX [--force]` | CLI 信箱鎖 → `NodeControl` → ord-gw 1 | 以 `ResetSeqNumFlag=Y` 重新登入，後果與步驟見[由我方重置 FIX 序號](/specs/core-modules#reset-seq) |
| `stop` | 直接寫 `NodeControl` → supervisor | [正常停止節點](#停止節點)：撤單並確認、讀完行情、對帳、寫完日誌，再結束。等到結束才返回 |
| `oob-kill` / `oob-reset` | 直接寫 `oob_kill` | 帶外急停不經 ctrl 與 core；重設僅在 core 不是 `ARMED` 時允許 |

信箱一次只服務一個 CLI（`cli_owner` 為其 pid，持有者已死時可接手）。ctrl 回覆 `SUBMITTED`／`REFUSED` 與 `command_id`；core 對每個 ctrl 來源指令寫回 `APPLIED`、`IGNORED` 或 `REJECTED`（含 ARM 拒絕遮罩），CLI 以結束碼回報：0 已套用、1 用法錯誤、2 找不到節點、4 拒絕／忽略、5 逾時、6 仍有掛單（`kill --strategy` 與 `stop`）。ctrl 在 push 與回覆之間崩潰時，重啟的 ctrl 會以新的 `command_id` 再送一次；所有可轉送的指令皆為冪等。

操作員 `disarm`、`estop` 或全域 `kill` 會設 `operator_hold`：之後 core 接管或 journal 恢復觸發的自動 `arm_request` 由 ctrl 丟棄並計入 `ctrl_auto_arm_suppressed`，直到操作員再下 `arm`。恢復流程不會推翻操作員的決定。

遙測：`llts-telemetryd` 每 200 ms 讀取 `md-gw` 與 `ord-gw` 以 HDR 直方圖寫回 `NodeControl` 的延遲統計，以 seqlock（`tel_seq` 寫入期間為奇數）發布一致的 `tel_*` 快照，並在 `telemetry.log` 追加一行。Prometheus 匯出、獨立 Probe Ring 與 T0–T5 `TraceSpan` **延後至 Linux 階段**。

## 二、為何採用「`llts-supervisor` + OS（`launchd`/`systemd`）」兩層管理？

許多初學者會問：「既然 Linux 有 `systemd`、macOS 有 `launchd`，為何還需要自建一層 `llts-supervisor`？」答案在於 **OS 級行程管理員不懂交易安全狀態機與微秒級共享記憶體語意**：

| 責任構面 | OS 層（`launchd` / `systemd`）負責 | 框架內建 `llts-supervisor` 負責 |
| :--- | :--- | :--- |
| **定位** | 機器級保底守護（只管 `llts-supervisor` 本身活著、設 ulimit / CPU affinity 初始權限、開機自啟） | 交易域編排者（懂 SHM、懂啟動閘門、懂崩潰撤單、懂 `TRADING = LOCKED/ARMED` 語意） |
| **共享記憶體生命週期** | 不了解 SHM 內部 Ring 結構，無法避免殘留舊檔或舊程序誤寫 | 啟動時原子遞增全域 **`boot_epoch`**，建立帶有 `boot_epoch` 標頭的全新 SHM Segment，杜絕跨重啟的殭屍映射 |
| **心跳偵測開銷** | `sd_notify` / socket ping 涉及 `syscall` 與核心排程，嚴禁出現在 SW Hot Path | **零 syscall SHM 心跳看門狗**：各工作程序每輪更新 `heartbeat_ns.store(now, relaxed)`；`supervisor` 於主迴圈 `reap_and_watch()` 輪詢，超時立即以 `SIGKILL` 強制收屍並觸發隔離與 Ring 恢復 |
| **就緒閘門（Readiness Gate）** | 只能判斷「行程啟動成功」或「Port 監聽中」 | 嚴格控制 **Stage 0 → Stage 5** 狀態轉移：未完成 Journal 排空與重播、交易所連線登入與三方對帳清零真實 `core_unknown_orders` 前，**硬性鎖死所有下單出口** |
| **跨程序保護動作** | 某程序崩潰只會單純重啟它，不會通知 `core` 撤單 | 偵測到 `llts-strategy` 崩潰或心跳超時，**立即通知 `llts-core` 批撤該策略全數在途委託**；若 `supervisor` 本身死亡或停止心跳，所有工作程序會自動偵測、立鎖 `oob_kill` 並安全退出 |

::: tip 零 syscall 看門狗參數與設計取捨（SUP-02）
SHM `heartbeat_ns` 看門狗可抓到行程未退出卻卡死（如 `SIGSTOP` 或無窮迴圈）的異常。因 macOS 排程抖動可達毫秒級，預設逾時設為**策略 250 ms（可由 `--strategy-leash-ms` 調整）、其他程序 2 s**，而非規格最初示例的 5 ms，以避免誤判；處置方式採 `SIGKILL` + `SIGCONT`（而非 `SIGABRT`），以確保 `waitpid` 收屍與 `producer_epoch` Ring 恢復的時序確定性。看門狗目前跑在 `supervisor` 主迴圈的 `reap_and_watch()`，已可避免額外執行緒同步複雜度。
:::

### 怎麼判定一個程序沒有回應

supervisor 看子程序、熱備 core 看主 core、子程序看 supervisor，用的是同一個元件（`common::HeartbeatWatch`，`include/llts/common/silence.hpp`）：

- **只看心跳的數值有沒有改變**，不拿自己的時間減對方寫入的時間。數值一變，累計就歸零；程序重啟或換了主 core 時也歸零。
- **只累計自己有在看的時間**：兩次檢查之間最多算時限的四分之一。觀察者自己被暫停、機器休眠後恢復，或讀完心跳後才被作業系統擱置，都只算一步，不會把正常的對方當成已死。
- **時限**：熱備接手 500 ms、策略 250 ms（`--strategy-leash-ms`）、其他程序與 supervisor 2 s。觀察者正常執行時，從最後一次心跳起算剛好是這個時間。
- **上限**：看到最後一次心跳之後，最多再檢查四次就會判定，不論每次相隔多久。所以判定不會無限期延後；觀察者自己被暫停過時，恢復後最多再等一個完整時限。機器太忙、兩次檢查相隔超過時限的四分之一時，判定會變慢，最慢是相隔時間的四倍。
- **實測**（8 核 Mac，每項 20 次，同時跑 3 個單元測試，和完整回歸的負載相近）。改用這個方式前後的中位數相同，括號內是最長的一次：策略 250 ms 時限（修正前 364 ms，修正後 323 ms）、閘道 2 s（2,019 ms、2,225 ms）、熱備 core 2 s（2,024 ms、2,222 ms）、熱備接手的新 epoch 500 ms（552 ms、503 ms）、新主 core 可用（617 ms、517 ms）。沒有負載時，修正前量 40 次、修正後量 30 次，中位數同樣相同；熱備接手最長是 510 ms 與 771 ms，後者只有一次，其他都在 540 ms 內，推測是熱備自己停頓了一段時間。
- **啟動中的程序**（`STARTING`）也看心跳，時限 5 s：
  - 只看有沒有進展，不限制啟動總共要多久。等行情或等交易所登入的程序照常送心跳，等多久都不會被替換。
  - 讀回很長的 WAL 或行情紀錄時，每個分段與每 4,096 筆送一次心跳（`persistence::scan_progress`），所以重播很久不會被當成停住。
  - 5 秒沒有心跳就視為停住，和執行中的程序一樣：`SIGKILL`、套用該角色的隔離規則、重新啟動，並計入 `hangs_detected`。log 會寫 `while starting`。
  - 時限比執行中的程序長，因為第一次心跳之前，作業系統要先載入程式並對映共享記憶體，機器忙碌時較慢。實測 8 核 Mac 同時跑 16 個空轉程序、逐一重啟各角色：一般建置 10 輪，最長 48 ms 沒有心跳，最久的啟動 143 ms；TSan 建置 5 輪，最長 533 ms 沒有心跳，最久的啟動 3.7 s。
- **程序已經結束**時不靠心跳：supervisor 由 `waitpid` 得知，子程序在心跳停 50 ms 後檢查 supervisor 是否還在，兩者都立即處理。

core 對 journald 心跳停止 500 ms 就進入 `CANCEL_ONLY` 的條件不用這個方式：它偏安全，而且會自行恢復。心跳的時間比現在晚 500 ms 以上（計數器倒退過）也視為停止。

### 停止節點

正常停止只有一條路徑。以下四種方式走的都是它：

- `llts_node ctl <tag> stop`，會等到節點結束，並回報結果。
- 在節點的終端按 Ctrl-C（SIGINT）。
- 對 supervisor 送 SIGTERM 或 SIGHUP（例如 `systemd`、`launchd`，或關閉終端）。
- `--duration-ms` 到期。

supervisor 依序執行：

| 步驟 | 內容 | 時限 |
| :--- | :--- | :--- |
| 1. 停止送新單並撤單 | core 不再接受新單與改單，硬體規則撤下，撤掉全部掛單。被交易所拒絕的撤單每秒再送一次。掛單歸零後，再向兩個交易所查詢一次，確認真的沒有掛單 | `--cancel-drain-ms`，預設 10 秒 |
| 2. 讀完行情 | 凍結行情來源，等 md-gw 讀完並比對筆數（`md drain`）。停止前 md-gw 或模擬器重啟過時，筆數已重新計算，改為等到 0.1 秒內沒有新行情 | 2 秒；有 `--md-rate` 時 30 秒 |
| 3. 對帳 | 比較本地與每個交易所的部位 | 2 秒 |
| 4. 寫完日誌、停程序 | 設 `workers_stop`；core 寫下最後狀態，journald 全部落盤後離開 | 3 秒，之後 `SIGKILL` |

啟動途中收到要求時，直接從第 4 步開始，因為還沒有任何委託。

**停止途中有程序當掉或停住**：第 1 到第 3 步仍需要它的才會重啟，例如少了 ord-gw 就沒有人撤單，少了 ctrl 就不能 `ctl estop`。策略與 telemetryd 不再啟動。進入第 4 步後不啟動任何程序，也不會把正在離開的程序當成停住。重啟的 core 與 ord-gw 接續停止：不再上膛，並撤完剩下的掛單。

**停止有總時限**：每一步都有上表的時限，程序不斷當掉也不會延長。到時限仍沒完成時，輸出會寫明是哪一步、還有哪些單，結束碼不是 0。

supervisor 的結束碼：

| 結束碼 | 意義 |
| :--- | :--- |
| 0 | 沒有掛單，行情、部位與日誌都核對完成 |
| 6 | **時限內仍有委託沒有確認結束**。輸出會逐筆列出交易所、委託編號、策略、買賣、數量、價格與狀態。請到交易所確認這些單 |
| 1 | 節點自己的紀錄沒有掛單，但有其他問題：連線中斷所以無法向交易所確認、部位不符且沒有人確認過或無法比較、日誌沒寫完、沒有讀完行情（筆數不符，或停止途中行情程序當掉） |

`ctl stop` 的結束碼：0 與 6 同上，其他問題為 4，等不到結果為 5。

**再按一次 Ctrl-C**：不再等交易所，直接進到第 4 步。日誌仍會寫完，沒有確認的單一樣會列出，結束碼為 6。0.5 秒內的重複訊號算同一次，因為終端與外層腳本可能各送一次。`ctl stop` 重複執行只會跟著等，不會變成強制。

**子程序不理會這三種訊號。** Ctrl-C 會送給終端裡的每一個程序；子程序若跟著結束，就沒有人撤單了。它們只聽 supervisor 的指示。要演練單一程序當掉，請用 `kill -9`。

**急停不依賴這條路徑。** 停止卡住或 supervisor 沒有反應時，`ctl estop` 與 `ctl oob-kill` 照常有效。

### 啟動參數檢查

`llts_node` 的每個子指令都會先檢查參數，有錯就不啟動、不送出任何指令，以 1 結束並指出是哪一個參數：不認得的參數、缺少值、不是數字、超出範圍，或同一個參數給了兩個不同的值。給兩次相同的值可以。

### 輸出沒有人讀時 {#output}

終端被 Ctrl-S 停住，或接收輸出的程式卡住時，節點照常運作。每個程序由另一條執行緒負責輸出，主迴圈從不等待。放不下的輸出會丟棄並計數：

- `ctl <tag> status` 顯示 `OUTPUT NOT READ: N line(s) …`。
- 恢復讀取後，輸出中會有一行寫明少了幾行。

策略程式自己寫的 `printf` 不在此列：它會卡住該策略的程序，看門狗會把它當成卡死處理。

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
    Stage4: "Stage 4: 三方對帳閘門 (core × ord-gw 視圖 × 交易所 Open Orders)"
    Stage5: "Stage 5: 策略上線 & 授權 ARM_TRADING"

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
| **Stage 1**<br>基礎設施就緒 | `llts-journald`<br>`llts-telemetryd`<br>`llts-ctrl`<br>`llts-hw-sim`<br>*(測試含 `exchange-sim`)* | `LOCKED` | 落盤服務開啟最新分段檔並檢查尾端 CRC（重啟時逐位元比對已附加未釋放重疊區）；遙測開啟計數器日誌；控制面綁定指令 Ring；`hw-sim` 建立 `HalDeviceModel` 並以 arm=0、無規則狀態待命（硬體額度在 core 對帳完成並發布規則前一律為 0）。測試環境同步於 Stage 1 啟動模擬交易所 `exchange-sim`。 | 基礎設施程序皆回報 `STATE_READY` 且開始更新 `heartbeat_ns`。 |
| **Stage 2**<br>核心重播恢復 | `llts-core` | `LOCKED` | 每次冷啟動建立新 capture；`core` 崩潰後的替換實例以「已持久化的 WAL 前綴 + `jtp` ring 中尚未持久化的 frame」還原委託、回報、對帳修正與策略狀態（不重送 `NEW` / `REPLACE`；已決定的撤單在對帳後補送），前綴不完整或含 `GAP` 則以空狀態啟動並鎖存 `journal_fault`（熱備 core 另以快照 + 磁碟 WAL + journald 複寫預先套用，接手時只需補 `jtp` 尾端；跨 boot 承接仍屬規劃）。凡還原後未達終態之在途單一律標記為 **`UNKNOWN`**（保留曝險不釋放）。 | 前綴序號連續且每筆可解碼，設定 `core_replayed = 1` 並回報真實 `core_unknown_orders`；若 `journald` 停擺則由反壓鎖在 `CANCEL_ONLY` 不得上膛。 |
| **Stage 3**<br>閘道上線與建簿 | `llts-md-gw`<br>`llts-ord-gw ×2` | `LOCKED` *(出口為 cancel-only)* | `md-gw` 完成 A/B 仲裁與 Snapshot + Incremental 補包（無效簿期間發出 `FLAG_STALE`）；`ord-gw` 建立 OUCH/FIX Session（FIX 序號持久化於 SHM）。 | `md_synced == 1` 且兩場 `session_active == 1`；出口閘門（`ARMED && !oob_kill && !journal_cancel_only && !journal_fault`）維持鎖定（僅放行撤單）。 |
| **Stage 4**<br>三方對帳清零 | `llts-core` + `ord-gw` + `exchange-sim` | `LOCKED` *(僅允許對帳撤單)* | `core` 向各 `ord-gw` 送出 `RECONCILE_REQUEST`。`ord-gw` 向交易所查詢 Open Orders（帶出站串流位置 `out_pos`），處理回報到 `out_pos` 後進行三方比對：交易所列送給 core；只在視圖的活單以 `REJECTED` 結案；只在交易所的單加入視圖。core 據此解除 `UNKNOWN`、以 `REJECTED` 結案 ghost 單、收養並撤掉 orphan 單。交易所 drop copy 另經 `dc<v>` ring 直接進 core（GW-01，組 C 決議 3，見[核心子系統規格](/specs/core-modules)）。 | `core_reconciled == 1` 且真實 **`core_unknown_orders == 0`**。 |
| **Stage 5**<br>策略就緒與授權解鎖 | `llts-strategy ×2`<br>`llts-ctrl` | `LOCKED` → **`ARMED`** | 啟動策略程序並等待收滿預熱快照；`ctrl` 送出帶 per-boot 授權 token、操作員 ID 與單調遞增 `command_id` 的 `ARM_TRADING`。`core` 經 `CoreArmAuthority`（`MultiLayerKillSwitch::try_unlock`）確認 token、非重放、已對帳、`unknown == 0`、`md_synced`、WAL 健康且無 fault、**`oob_kill == 0`** 後才寫入 `ARMED`，各熱路徑隨即開啟 `AllocationGuard`。**supervisor 在這一步完成前不會從其他路徑請求解鎖**：啟動期間 WAL 反壓解除或 core 重啟對帳完成，都等這一步統一送出（`tests/test_boot_arm_gate.cpp`）。 | 所有策略與熱備 core 皆 `STATE_READY`，且授權 `ARM_TRADING` 通過全數閘門並寫入 `CONTROL_APPLIED`；有設 `--hw-rule` 時，core 在 `ARMED` 之後才對 `hw-sim` 送心跳並發布規則；心跳中斷超過 `--hw-wd-us`（預設 5 ms）時，裝置自行鎖住出口。 |

---

## 四、單一程序崩潰影響與重啟隔離矩陣

「系統會不會崩潰」不是假設題，而是必考題。以下矩陣明確規定 **9 類程序各自發生 `SIGKILL` / `SEGFAULT` / 心跳凍結時** 的即時保護反應、影響範圍與安全恢復程序：

| 崩潰程序 | 即時保護動作（毫秒級自動處置） | 對其他程序的影響 | 重啟與恢復策略 |
| :--- | :--- | :--- | :--- |
| **1. 單一 `llts-strategy` 崩潰** | `llts-supervisor` 偵測退出或 `heartbeat_tsc` 超時，立即通知 `llts-core`：<br>① 停用該策略的 Intent Ring 消費並標記 `STRATEGY_FAULTED`<br>② **立即自動批次撤銷該策略所有在途未結委託（Mass Cancel）**<br>③ 保留其已成交部位於風控總帳，鎖定其開倉權限<br>④ 規則屬於該策略時[撤下硬體規則](/specs/hw-sw-codesign#hw-stop)並收回未用的額度 | **其他策略完全零中斷**；`llts-core`、`md-gw`、`ord-gw` 正常持續交易 | 產出 Core Dump 告警；可選擇隔離該策略或經人工確認後以遞增 `producer_epoch` 單獨冷啟，不需重啟核心 |
| **2. `llts-core` 崩潰** | `llts-supervisor` 偵測後立刻將 `trading_state` 置為 `LOCKED`（`ord-gw` 切為 cancel-only，**保留現有交易所 Session 不斷線**），重設 core 輸出 Ring 的 `producer_epoch`；若為操作員 OOB 急停則另立獨立 sticky `oob_kill`，`core` 無法覆寫 | 新單全面凍結（安全優先）；行情與交易所連線保持存活 | **熱備 core 接手**（SUP-04，組 C 決議 5）：主 core 心跳停止 500 ms 後，熱備以 CAS 取得下一個 fencing epoch，`SIGKILL` 舊主（`SIGSTOP` 卡死的舊主同樣處理），等 supervisor 回收舊主並 fence ring（寫入 `ha_fenced_pid`）後才 bind；補上 `jtp` 未持久化尾端（快照與 WAL 早已套用），所有未結單轉 `UNKNOWN`，等兩個 `ord-gw` 都公布 `gw_fenced_epoch ≥` 新 epoch → Stage 4（與活著的 `ord-gw` 對帳清零 `UNKNOWN`）→ 經授權 `ARM_TRADING` 重新上膛。舊 epoch 的殘留委託在 `ord-gw` 被 `FencingGate` 拒絕。死掉的 slot 重啟後成為新的熱備（熱備本身崩潰只重啟，不鎖單）；若 core 拒絕（例如剛重播完 WAL 尚未低於收單門檻、`md_synced` 短暫為 0），supervisor 每次拒絕後以新 `command_id` 重送，最長 60 s，遇到 `DISARM`、OOB 急停、關機、journal fault 或 journal 恢復流程即停止。若 core 在啟動期間崩潰，重新上膛交給 Stage 5 |
| **3. 單一 `llts-ord-gw` 崩潰** | `supervisor` 清除該場 `session_active` 並遞增 exec Ring `producer_epoch`；`llts-core` 偵測連線由 1→0 後，**立即將該場所有未確認終態的委託標記為 `UNKNOWN`**（保留風控額度不釋放、不自動改路由） | 僅影響該場委託；另一場仍正常運作（掛單逾時 5 秒亦轉 `UNKNOWN` 並觸發對帳） | `supervisor` 重啟該 `ord-gw` 並以持久化序號重連 Logon；重連後觸發該場線上對帳（預配置零分配表），確認終態並清零 `UNKNOWN`。只是連線斷線、程序仍在時，`ord-gw` 自己重新登入並對帳，見[委託連線斷線與自動重新登入](/specs/core-modules#session-relogin) |
| **4. 單一 `llts-md-gw` 崩潰** | `supervisor` 清除 `md_synced` 並遞增行情 Ring `producer_epoch`；`md-gw` 重啟補包期間主動發布帶 **`FLAG_STALE`** 的快照，`core` 依 `md_synced == 0` 與 `FLAG_STALE` 立即封鎖新開倉單（撤單照常放行） | 策略停止報價、`core` 拒絕新開倉，既有撤單與平倉保護不受阻 | `supervisor` 重啟 `md-gw` 並走 Snapshot + Incremental 重建委託簿，待 `BOOK_SYNCED` 後解除 `FLAG_STALE` |
| **5. `llts-journald` 崩潰 / 停止 / 變慢** | **現況**：core 對 WAL ring 只嘗試一次、絕不自旋；`journal_lag` ≥ 50 % 告警，≥ 75 % 或 journald 心跳停止 ≥ 500 ms（且有待寫紀錄）時由 **core 自己**鎖存 `CANCEL_ONLY`：記錄並執行 `CANCEL_ALL`、停止讀行情、拒絕 NEW，撤單與回報照常；ord-gw 出口閘門同時檢查此鎖存。ring 真的滿了則寫入 `GAP` 並鎖存 fault | 降級期間只有撤單與回報；耗盡時有明確缺口標記，不覆寫、不靜默丟棄 | 心跳停止 2 s 由看門狗 `SIGKILL` 並重啟；新 journald 修補尾端、逐位元組比對「已附加未釋放」的重疊紀錄後續寫。lag 歸零後 core 重新對帳，確認雙方無在途單且部位一致才接受**屏障之後**的授權 `ARM_TRADING`；`GAP` 不在程序內恢復。詳見[核心 WAL 反壓與混合 Journaling](/specs/journal-backpressure) |
| **6. `llts-telemetryd` 崩潰** | `supervisor` 偵測退出並無狀態重啟；熱路徑僅寫 SHM 計數器，完全不依賴 `telemetryd` 存活 | **對交易快路徑 100% 零影響** | 直接無狀態重啟 `telemetryd` 繼續讀取 `NodeControl` 計數器 |
| **7. `llts-ctrl` 崩潰** | 既有運行狀態不受影響；`supervisor` 與 OOB 路徑仍可直接寫入獨立 sticky `oob_kill` 鎖死 `ord-gw` 出口閘門 | **對交易快路徑 100% 零影響**；僅暫時無法透過 `ctrl` 下發新的 `ARM_TRADING` | `supervisor` 重設 `cc` Ring `producer_epoch` 並無狀態重啟 `llts-ctrl`（以新 `generation` 確保 `command_id` 單調遞增） |
| **8. `llts-supervisor` 崩潰 / 卡死** | 各工作程序監看 `supervisor_heartbeat_ns`（正常操作零 syscall；靜默逾 50 ms 才檢查 `getppid()` / `kill(sup_pid, 0)`，或逾 2 秒 leash 判定失聯；自己被暫停的時間不算，見上文「怎麼判定一個程序沒有回應」）。第一個偵測到的可寫程序立即**鎖存 `oob_kill = 1`、`TRADING = LOCKED`、`quiesce = 1` 與 `orphan_shutdown`**（SUP-01(1)），之後**依序安全停機**（組 C 決議 4）：<br>① 策略、md-gw（寫入 `MD_END`）、telemetryd、ctrl 立即退出；<br>② core 因 `quiesce` 記錄並執行 `CANCEL_ALL`，等到沒有活單（最多 2 s），寫入 `CORE_STATE` 後退出（`orphan_core_flat`）；<br>③ ord-gw 持續送出撤單並把回報帶回，直到 core 退出且委託 ring 清空（最多 3 s）；<br>④ journald 持續落盤到 core 的最後一筆紀錄並 `fsync`（`journal_done`）；<br>⑤ exchange-sim（代表外部交易所）在兩個 ord-gw 都退出後才結束（最多 4 s） | 整個節點鎖單、撤光、落盤後停機，絕不在無監管下繼續下單；capture 可完整離線重播 | **不做 Attach 接管**：需由操作員或上層守護重新冷啟動節點（新 capture）。`tests/test_node_safety.cpp` 的 `NodeWorkersSelfLockAndExitWhenSupervisorDies` 驗證：venue 在場單 0、core 部位 = venue 成交淨額、`journal_done = 1`、`llts_node replay` 判定 OK |
| **9. `llts-hw-sim` 崩潰** | `supervisor` 清除 `hw_device_ready` 並呼叫 `hwa.recover_after_producer_crash()`；core 不再對該裝置發布新規則，未見 `RULE_FIRED` 的硬體預留額度保持鎖定、不轉給軟體 | 軟體交易路徑不受影響；裝置存活期間已送出的硬體單以 `HW_AUDIT` 入帳，對帳與 drop-copy 以相同規則收編 | supervisor 以新 `hw_device_gen` 重啟裝置；core 偵測到新世代後先 arm=0 + Kill，等待 `hwc` 清空與 3 ms，再於非作用中 bank 發布空規則庫、重設看門狗與心跳，之後才重新武裝規則（core 熱備接管時同樣執行此重新同步） |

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
2. **崩潰隔離與 `producer_epoch` 遞增（簡化恢復協定與設計理由，IPC-01）**：
   - 當 `llts-supervisor` 透過 `waitpid` 確認舊生產者行程已完全死亡後，呼叫 `recover_after_producer_crash()`：將 `producer_state` 置為 `FAULTED`，僅將**未提交的空閒槽位區段**清零（保留 `[read_idx, write_idx)` 內已提交的有效事件供消費者繼續消化），將 `producer_epoch` 原子遞增並轉回 `INIT`，隨後拉起新生產者呼叫 `producer_bind()`。
   - **為何省略「等消費者排空」與 `ack_epoch` 握手**：消費者本來就只讀取 `[read_idx, write_idx)` 區間的已提交資料，而清理只觸及 `write_idx` 之後的未提交空閒區，兩者永不重疊；且恢復動作嚴格在 `waitpid` 確認舊行程死亡後執行，不存在並行寫入的殭屍生產者，因此無需額外阻斷消費者做 `ack_epoch` 握手。
3. **跨重啟防殭屍寫入（Zombie Writer Defense）**：
   - `supervisor` 嚴格在 `waitpid`（必要時先送 `SIGKILL`）確認舊行程回收後才執行 `recover_after_producer_crash()` 與 `spawn()`，配合 `boot_epoch` 與 `producer_epoch` 確保絕無兩代生產者同時寫入同一條 Ring。

---

## 下一步閱讀

掌握多程序隔離與生命週期閘門後，下一章將深入貫穿整個系統血脈的資料契約：[內部通用二進位訊息格式規格](/specs/canonical-protocol)。
