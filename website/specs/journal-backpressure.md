# 核心 WAL 反壓、混合 Journaling 與離線重播

本章規定 `llts_node` 多程序節點的**持久化與重播契約**：core 的單一寫入者 WAL 如何在 journald 變慢、停止或被殺時維持「不丟失、不覆寫、可驗證」，行情如何由 md-gw 獨立記錄，以及離線重播到底驗證了什麼、沒驗證什麼。

::: info 適用範圍與版本
本章描述的是**目前已實作**的行為（`include/llts/persistence/node_wal.hpp`、`node_market.hpp`、`node_decisions.hpp`、`node_replay.hpp`、`apps/llts_node.cpp`），capture 格式版本 `kVersion = 12`（較舊版本的 capture 以 `VERSION` 拒絕重播，見[版本與相容性](#capture-version)）、分段格式 `kSegFormatVersion = 2`。標示「規劃」的段落尚未實作。
:::

---

## 一、與原「Ring Tap 零反壓」方案的差異

原規格（[總體架構](/architecture/overview)、[多程序拓撲](/architecture/process-lifecycle)早期版本）把 journald 畫成「唯讀旁聽所有 Hot Path Ring 的 Ring Tap」，並宣稱「零反壓」。實作後發現這個說法在三個地方不成立：

| 構面 | 原 Ring Tap 方案 | 現行實作 | 理由 |
| :--- | :--- | :--- | :--- |
| 誰寫 WAL | journald 旁聽每條 Ring | **core 是唯一定序寫入者**，把它實際消費的輸入與產生的輸出依序寫入私有 `jtp` SPSC ring，journald 只負責搬到磁碟 | 旁聽多條 Ring 無法得到 core 真正的**跨 Ring 消費順序**；而確定性重播需要的正是這個順序 |
| 行情 | 經 Ring Tap 全量進 core WAL | **md-gw 自己記錄原始輸入**（A/B 封包含接收時間、仲裁 poll、snapshot 補包），core WAL 只記「實際套用的發布序號 + CRC」 | 行情量比交易事件大一到兩個數量級；混合記錄讓 core WAL 保持小、md-gw 的記錄不經 core |
| 反壓 | 「零反壓」 | **有界緩衝 + 明確降級**：不自旋、不丟棄、不覆寫；滿了就停止新單、只做撤單與回報，真耗盡時寫入可驗證的 GAP 標記 | 舊實作在 `jtp` 滿時 `push_blocking` **無界自旋**：journald 一停，core 卡死，連撤單與回報都停。真正的零反壓只能靠「丟」，而 WAL 不能丟 |
| 何時可以送單 | 未定義 | 新單在**入列 WAL 之後**才路由；不等 fsync | 等 fsync 會把磁碟延遲帶進熱路徑；改為以入列為門檻，並以反壓狀態機控制風險窗 |
| 重播 | 宣稱 bit-identical | 只對本章列出的範圍宣稱，並由 `llts_node replay` 實際逐筆比對 | 「只記最新序號」不構成確定性；必須連同時間、健康狀態、閘門決策與跨 Ring 順序一起記錄 |

---

## 二、資料流與三種保證

```mermaid
flowchart LR
    subgraph MD["md-gw (每個 generation 一段)"]
        A["Line A / Line B 封包"] --> REC1["append market/ (先記錄)"]
        REC1 --> ARB["A/B 仲裁 → Gap 補包 → L3 Book"]
        ARB --> PUB["發布 Book5<br/>id = (generation, n)"]
    end
    PUB -->|"SPMC mkt"| STRAT["strategy ×2"]
    PUB -->|"SPMC mkt"| CORE
    STRAT -->|"intent ring ×2"| CORE["core<br/>(單一寫入者)"]
    ORD["ord-gw ×2"] -->|"exec ring ×2"| CORE
    CTRL["supervisor / ctrl"] -->|"command ring ×2"| CORE
    CORE -->|"Producer::put()<br/>入列，不等待"| JTP[("jtp SPSC<br/>128 B frame")]
    JTP -->|"frame_at() 依序讀"| JD["journald"]
    JD -->|"append + group commit<br/>(msync + fsync)"| DISK[("journal/")]
    JD -.->|"commit 後才前移 read_idx"| JTP
    DISK --> RP["llts_node replay"]
    MDDISK[("market/")] --> RP
    REC1 --> MDDISK
```

| 階段 | 何時成立 | 能撐過 | 撐不過 |
| :--- | :--- | :--- | :--- |
| **ENQUEUED（入列）** | `Producer::put()` 回傳 `true`：frame 已在 supervisor 擁有的 SHM ring | core / journald `kill -9` | 主機斷電、supervisor 退出（SHM 被 unlink） |
| **APPENDED（已附加）** | journald 已複製進 `mmap` 分段 | journald `kill -9`（page cache 仍在） | 主機斷電 |
| **DURABLE（已持久化）** | journald 的 group commit（`msync(MS_SYNC)` + `fsync`）涵蓋該筆 | 主機斷電（以 OS 對 `fsync` 的保證為限，見限制） | 儲存裝置本身說謊 |

路由規則：**NEW 在 ENQUEUED 之後才送往 ord-gw**；若入列失敗（只會在 GAP 後發生），該 NEW 不送出並在本地結案為幽靈單。撤單即使入列失敗也照送——讓節點永遠可以把風險降到零。

journald 只在 group commit 成功後才把 `read_idx` 前移（`Consumer::commit()`），所以 ring 內未持久化的 frame **不會被覆寫**；`journal_lag = tail − synced` 就是「已入列但尚未持久化」的筆數。

---

## 三、有界緩衝與反壓狀態機

`jtp` 預設 65,536 個 64 B slot = **32,768 個 128 B frame**（`--jtp-slots` 可調，測試用 1,024 / 4,096）。每筆 WAL 紀錄恰好一個 frame，因此 `write_idx / 2` 就是崩潰原子的紀錄序號。

| 門檻（佔 frame 容量） | 觸發 | 行為 |
| :--- | :--- | :--- |
| ≥ 50 % | `Producer::check()` | `journal_alerts` +1、supervisor 印 `JOURNAL ALERT`（降到 25 % 以下才會再次告警） |
| > 75 % − 4 frame | `Producer::can_admit()` | 不再接受新單與行情讀取；4 frame 預留給「輸入 + 委託 + 回報 + 餘裕」 |
| ≥ 75 %，或 journald 心跳 ≥ 500 ms 且 lag > 0 | `Producer::check()` | 鎖存 `journal_cancel_only`，`trading_state = CANCEL_ONLY` |
| ring 全滿 | `Producer::put()` 第一次失敗 | 鎖存 `journal_gap_first`、`journal_fault`；之後**所有**紀錄都不寫入、只計數 |

```mermaid
stateDiagram-v2
    [*] --> ARMED
    ARMED --> ALERT: lag ≥ 50%
    ALERT --> ARMED: lag < 25%
    ALERT --> CANCEL_ONLY: lag ≥ 75% 或 journald 停止
    ARMED --> CANCEL_ONLY: journald 停止 (心跳 ≥ 500 ms 且有待寫紀錄)
    CANCEL_ONLY --> DRAINED: lag = 0
    DRAINED --> RECONCILING: core 對兩個 venue 重新對帳
    RECONCILING --> READY: 本地與 venue 皆無在途單\n且沒有未確認的部位差額
    READY --> ARMED: 屏障之後簽發的 ARM_TRADING
    CANCEL_ONLY --> FAULT: ring 全滿 → GAP
    FAULT --> FAULT: 只撤單與回報；不在本次 capture 內恢復
```

### 進入 CANCEL_ONLY 時 core 做什麼

1. 記錄並套用一筆內部 `CANCEL_ALL`（`src_id = 2`）：解除 core 的 armed 旗標並對所有在途單送撤單。
2. 停止讀取行情（保留預留空間給撤單、回報、控制）。
3. 策略意圖照常消費並記錄，但 `enabled = 0`，NEW 一律以 `TRADING_LOCKED` 拒絕；撤單照常處理。
4. 回報**永不**因反壓而停：先記錄、再套用、再 `consume`。
5. ord-gw 出口閘門同時檢查 `trading_state == ARMED`、`journal_cancel_only == 0`、`journal_fault == 0`，即使 core 與其他程序之間有競態，閘門也會擋下 NEW。

### 恢復條件（全部成立才接受 ARM）

- `journal_fault == 0`（GAP 或 IO 錯誤永不在程序內恢復）。
- lag 歸零後，core **重新**向兩個 ord-gw 對帳，且仍保持 lag < 25 %、journald 心跳新鮮。
- 本地在途單 = 0、兩個 venue 的在途客戶單 = 0。
- 每個 venue 的 core 部位都等於該 venue 的成交淨額，或差額已由操作人員[確認](#position-diff)。
- md-gw `BOOK_SYNCED`、兩個 session 皆 ACTIVE。
- `ARM_TRADING` 的簽發時間晚於 core 宣告 `journal_recovery_ready` 時記下的**屏障**：任何在降級前排隊、或在恢復判斷前簽發的舊 ARM 都會被記為 `CONTROL_IGNORED`，不會意外解鎖。

supervisor 看到 `journal_recovery_ready` 後每 100 ms 最多請求一次 ARM，結果（套用或忽略）都寫進 WAL。

停在 `CANCEL_ONLY` 時，`ctl <tag> status` 與 supervisor 的記錄會列出還在等什麼：

```text
CANCEL_ONLY for 5.2 s, waiting for: [position difference not accepted]
position OUCH instrument=1  here=50 venue=33  difference=+17 NOT ACCEPTED  compared 0.0 s ago
position FIX  instrument=1  here=-4 venue=-4  difference=+0 ok  compared 0.0 s ago
```

### 部位差額與人工確認 {#position-diff}

對帳只比對場上委託。閘道與 drop copy 都漏掉的成交，只有比較部位才看得出來，所以有未確認的差額時不會自動恢復。最常見的原因是交易所重啟後遺失了先前的成交記錄，這種差額不會自己消失。

**處理步驟。**

1. 看狀態的差額（這裡的部位減去交易所的成交淨額），並向交易所或結算單位核對實際部位。
2. 核對無誤後輸入同一個數字：`llts_node ctl <tag> accept-diff OUCH 17`。
3. 其他恢復條件都成立時，節點會自行恢復。

不必等到停住才確認。交易所重啟、對帳完成後，交易中就能查看並確認，之後發生反壓時便會自動恢復。

**確認的效力。**

- core 收到指令時以當下的數字重新比對，不符就拒絕並顯示目前的數字。連線中斷、正在對帳、有結果不明的委託，或差額還在變動時也會拒絕。
- 只解除部位差額這一項。不修改 core 的部位，也不解除人工 kill、虧損 kill、`DISARM` 或其他停止原因。
- 只對這一個數字、這個交易所的這份成交記錄有效。差額改變或交易所再次重啟，確認就失效；之後差額變回原來的數字，也要重新確認。
- 每個交易所分開確認，一正一負不會互相抵銷。節點目前只交易一個商品；紀錄格式與 `--instrument` 選項可以容納多個。
- 寫進 WAL（時間、交易所、商品、數字、操作人員），core 換手與重新啟動後仍有效，離線重播結果相同。整個節點冷啟動會建立新的 capture，部位從 0 開始，確認不會沿用。

**比較的時點。** 交易中一直有成交在途，直接相減會看到短暫的差額。因此只在一致的時點比較：交易所把成交淨額和對應的 drop copy 一起更新，core 讀完這個交易所的所有 drop copy 之後才相減。差額維持 200 ms 不變才會顯示、告警或接受確認；`compared` 是上一次比較的時間。

::: warning 接真實交易所時的限制
交易所的成交淨額目前由模擬交易所提供。真實交易所需要累計成交或部位查詢才能做這個檢查。沒有這項資料時，狀態顯示 `the venue gives no figures: CANNOT BE COMPARED`，不會當成沒有差額；反壓後也不會自動恢復，需要核對部位後重新啟動節點。
:::

**啟動期間的反壓**：第 5 階段完成解鎖之前，supervisor 不會因為反壓解除而請求 ARM；交易維持未解鎖，由第 5 階段最後一步統一送出。那一步每 200 ms 重送，直到 core 接受，因此啟動期間發生過反壓也不會卡在未解鎖（`tests/test_boot_arm_gate.cpp`）。

### 耗盡時的安全行為與 GAP

- **不自旋、不覆寫、不靜默丟棄**：ring 滿時該筆紀錄不寫入，第一個缺失的序號 `gap_first`、缺失筆數與種類位元遮罩寫進 NodeControl。
- 一有空位，core 就在**恰好** `gap_first` 這個序號寫入 `GAP{first, count, kinds}`，之後不再寫入任何紀錄（替換上來的 core 也繼承這個鎖存）。日誌因此是「完整前綴 + 明確缺口標記」，絕不會在缺口之後悄悄續寫。
- 撤單、回報、策略通知照常進行；實測 GAP 後 core 與 venue 在途單都回到 0。
- 若在 GAP 之後 core 崩潰，替換的 core 無法還原完整狀態：它以**空狀態**啟動、維持 fault，經對帳收養所有 venue 上的在途單並撤銷（部位交由外部對帳）。
- 恢復方式：操作員確認外部部位後重啟節點；新的 `boot_epoch` 產生全新 capture。

---

## 四、崩潰恢復

| 崩潰 | 恢復方式 | 驗證 |
| :--- | :--- | :--- |
| journald `kill -9`（含在 append 與 release 之間） | 新 journald 先修補尾端（見下），掃描 `journal/`，對 `read_idx` 之後、磁碟上已存在的每一筆**逐位元組比對** ring 中保留的 frame；一致才 `fsync` 舊分段並前移 `read_idx`，從下一個新分段續寫 | 任何不一致（或已確認的前綴缺損）→ 拒絕恢復、鎖存 fault、ring 不釋放 |
| journald 被 SIGSTOP（看門狗 2 s 後 SIGKILL） | 同上；停止期間 core 依第三節降級 | 測試：停 3 s 後被重啟、無洞、replay OK |
| 主 core `kill -9` / `SIGSTOP` | 熱備 core 取得新 fencing epoch 並 `SIGKILL` 舊主；supervisor 回收舊主後鎖單並 fence core 的 ring（`recover_after_producer_crash` 只清空**空閒** slot，未消費的 WAL frame 保留）。熱備早已套用「快照 + `journal/` 已持久化的前綴」，bind 後只補 ring 中尚未持久化的 frame（`restore(..., from_seq)`），寫入帶新 epoch 的 `CORE_START`，再對帳 | 前綴不完整、含 GAP、序號不連續 → 以空狀態啟動並鎖存 fault |
| 熱備 core `kill -9` | 只重啟；新的熱備載入最新快照（`wal_seq ≤ journal_durable`、CRC 相符），再從磁碟與複寫 ring 追上 | 主 core 與交易不受影響 |
| md-gw `kill -9` | 新 md-gw 修補 `market/` 尾端，以新的 `generation` 寫 `MD_START`，從頭重建 L3 簿（snapshot 補包） | 發布序號帶 generation，不與舊 generation 混淆 |
| 寫入者在 append 中途被殺 | `repair_tail()`：只接受**最新分段末端**的一筆未提交紀錄（清零），或最新分段標頭未寫完且無任何已提交紀錄（刪除） | 其他任何損壞（中段損毀、缺段、別的格式）一律拒絕 |

分段掃描（`scan_directory`）額外要求：分段編號從 0 連續、每段 `start_seq` 必須接在上一段之後、紀錄序號連續；別的格式版本回報 `FORMAT_MISMATCH`。因此**缺段不會被當成「比較短的日誌」**。

### journald 複寫與 core 快照（SUP-04，組 C 決議 5）

- **複寫**：每次 group commit 成功、公布 `journal_durable` 之後，journald 把剛持久化的 frame 推給每個**非主 core** slot 的複寫 ring（`rpl0` 給 slot 7、`rpl1` 給 slot 10），再釋放 `jtp` 槽位。複寫不阻塞：ring 滿時丟棄並計入 `ha_repl_dropped`。熱備發現序號跳號時，用 `apply_durable(dir, from, through)` 從磁碟補讀（最多每 20 ms 一次）。因為先公布持久化序號才推送，熱備收到的任何 frame 都已經在磁碟上。
- **快照**：熱備每 `--snapshot-every N` 筆（預設 200,000）把整個 core 狀態（`MultiStrategyCore` 全部表、SOR、ghost/orphan、drop copy 計數、`local_seq`、epoch 等）寫成 `snapshot/core-<wal_seq>.snap`。寫入順序是暫存檔、`fsync`、`rename`、目錄 `fsync`，只保留 2 份。標頭帶 capture id、WAL 序號、payload FNV-1a 與 core 狀態 CRC；載入時任一項不符就改用前一份。快照格式版本為 4（版本 2 的委託多一個 `cancel_owed` 旗標；版本 3 加上帳戶與連線的訊息名額，以及委託的撤單決定時間；版本 4 加上確認過的部位差額、每個交易所的部位，以及已計入成交的內容），其他版本的快照會被略過、改從完整 WAL 還原。對帳進行中的狀態不寫快照。
- **等價性**：`core_snapshot_plus_suffix_equals_full_history` 驗證「載入快照 + 套用其後紀錄」與「從頭套用」得到逐位元組相同的狀態與相同的輸出。

---

## 五、記錄內容（capture v7）

### 版本與相容性 {#capture-version}

重播會重算每一筆輸出並與紀錄逐位元組比較，所以**決策改變也要換版本**，即使紀錄的欄位配置沒有變。

| 版本 | 改變 | 相容性 |
| :--- | :--- | :--- |
| 1 | 初版 | — |
| 2 | `CORE_START` 增加 fencing epoch（組 C 決議 5） | 不讀版本 1 |
| 3 | 紀錄配置與版本 2 相同；撤單與改單交錯時的決策改變：改單被拒的 `STRATEGY_OUTPUT` 以 `exec_id` 帶後繼 ID，後繼 ID 被拒時改以原單回報，core 取消沒送成的改單時多一筆 `STRATEGY_OUTPUT`，替換 core 對帳後補送前任已決定的撤單，並由 `STRATEGY_OUTPUT` 得知前任在對帳時還原的改單 | 版本 2 的 capture 須用當時的執行檔重播；新執行檔回報 `VERSION`，不會誤判成 `MISMATCH`。每次冷啟動都建立新 capture，升級不需轉檔 |
| 4 | 紀錄配置與版本 3 相同；新單、改單因 core 的速率限制被拒時，`STRATEGY_OUTPUT` 的 `last_price_ticks` 帶可以重試的時間（之前為 0）；`UPDATE_PARAM` 新增目標 2（`--strategy-rate`，每個策略的訊息速率） | 版本 3 的 capture 須用當時的執行檔重播；新執行檔回報 `VERSION` |
| 5 | 紀錄配置與版本 4 相同；改單的後繼單還沒收到 `REPLACED` 時，`DROP_COPY` 裡它的成交會直接套用（先完成改單，再記成交），之前留給閘道路徑 | 版本 4 的 capture 須用當時的執行檔重播；新執行檔回報 `VERSION`。每次冷啟動都建立新 capture，升級不需轉檔 |
| 6 | 撤單有自己的 ACK 計時：交易所一直沒有回應時，委託轉為 `UNKNOWN` 並觸發對帳，仍在場就再送一次撤單；L3 委託簿放不下委託時，`md-gw` 改為標記行情失效並重新要快照，不再發布不完整的簿；`MARKET_READ` 由 32 B 增為 40 B，多了計價用的中價，虧損上限的急停因此能在重啟後還原；supervisor 自動送的策略 ARM 不再解除急停；`UPDATE_PARAM` 新增目標 3（`--max-loss-ticks`） | 版本 5 的 capture 須用當時的執行檔重播；新執行檔回報 `VERSION`。每次冷啟動都建立新 capture，升級不需轉檔 |
| 7 | 紀錄配置與版本 6 相同；`UPDATE_PARAM` 新增目標 4、5（帳戶與連線的[訊息上限](/specs/core-modules#message-limits)），目標 2 的 `param0` 可指定單一策略；`CANCEL` 帶旗標 `0x0100` 代表收回還留在閘道的改單；`STRATEGY_INPUT` 的健康欄位以第 18–31 位元記錄兩個閘道的撤單已經等了多久 | 版本 6 的 capture 須用當時的執行檔重播；新執行檔回報 `VERSION`。沒有設上限時，決策與版本 6 相同 |
| 8 | 紀錄配置與版本 7 相同；`STRATEGY_INPUT` 的來源 ring 為 `0xFFFF` 時只帶時間與 venue 健康，沒有意圖（策略沉默時推進 ack 逾時）；改單的 `REPLACED` 遺失而交易所只剩後繼單時，對帳由後繼單接手並補一筆 `REPLACED` 的 `STRATEGY_OUTPUT`；`DUPLICATE_ORDER` 不再關閉持有該 ID 的原單 | 版本 7 的 capture 須用當時的執行檔重播；新執行檔回報 `VERSION`。每次冷啟動都建立新 capture，升級不需轉檔 |
| 9 | 紀錄配置與版本 8 相同；`RECON_ROW` 的 `exec_id` 是它所回覆的對帳請求編號；`ADOPT_ORDER` 的訂單若是 core 已結案的單，代表重新納管；已結案的單收到成交時仍計入部位；交給策略的回報帶有買賣方向 | 版本 8 的 capture 須用當時的執行檔重播；新執行檔回報 `VERSION`。每次冷啟動都建立新 capture，升級不需轉檔 |
| 10 | 紀錄配置與版本 9 相同；撤單被以 `UNKNOWN_ORDER` 拒絕而 core 仍認為單子在場時，不當作撤單結束，等待後要求對帳；`UPDATE_PARAM` 新增 target 6（等待時間，ns） | 版本 9 的 capture 須用當時的執行檔重播；新執行檔回報 `VERSION`。每次冷啟動都建立新 capture，升級不需轉檔 |
| 11 | 行情[重新開始](/specs/core-modules#feed-restart)時丟棄舊簿並重建：`MD_REQUEST` 帶請求編號（8 B，之前沒有內容），`MD_SNAPSHOT_HEADER` 增加請求編號與 MoldUDP64 session（64 B，之前 40 B）；新增 `MD_STALLED`、`MD_SILENT`，表示因為沒有新行情而不再同步。core 的紀錄與決策不變 | 版本 10 的 capture 須用當時的執行檔重播；新執行檔回報 `VERSION`。每次冷啟動都建立新 capture，升級不需轉檔 |
| 12 | 操作人員[確認的部位差額](#position-diff)記為 `UPDATE_PARAM`，並成為 core 狀態與快照的一部分；快照另外保存每個交易所的部位。`exec_id` 相同但屬於另一張單的成交[會計入](/specs/core-modules#exec-reuse)，之前會丟掉 | 版本 11 的 capture 須用當時的執行檔重播；新執行檔回報 `VERSION` |
| 13 | 新增 `MD_PAUSED`（沒有內容）：`md-gw` [自己被暫停過](/specs/core-modules#pause)，簿要用之後才要求的快照重建；core 的行情年齡改從 `md-gw` 收到的時間起算；`STRATEGY_INPUT` 的行情失效旗標改為逐筆判斷，暫停前就決定的意圖也會帶上 | 版本 12 的 capture 須用當時的執行檔重播；新執行檔回報 `VERSION`。每次冷啟動都建立新 capture，升級不需轉檔 |
| 14 | 紀錄配置不變；對單一策略的 `KILL_SWITCH` 同時撤掉它的掛單；[被停用的策略](/specs/core-modules#strategy-stop)仍在場的單會隨 ack 逾時掃描再撤，包含撤單被拒之後 | 之前版本的 capture 須用當時的執行檔重播；新執行檔回報 `VERSION` |

每次 supervisor 冷啟動（`boot_epoch` 遞增）建立一個**不可重用**的 capture 目錄：

```text
<run-dir>/capture-<boot_epoch>/manifest   llts-capture version=14 capture_id=… boot_epoch=… ring_frames=…
<run-dir>/capture-<boot_epoch>/journal/   core WAL（journald 寫）
<run-dir>/capture-<boot_epoch>/market/    md-gw 原始輸入（md-gw 自己寫）
<run-dir>/journal、<run-dir>/market        相容用 symlink，指向目前的 capture
```

| 紀錄 | 誰寫 | 內容 | 用途 |
| :--- | :--- | :--- | :--- |
| `CORE_START` | core | 版本、capture id、generation、fencing epoch | 標記一次 core 啟動；replay 在此重建替換 core 的狀態，並套回該實例的 epoch（委託 `header.seq` 的高位） |
| `MARKET_READ` | core | 發布 id（含 md generation）、exchange seq、接收時間、整個 256 B 快照的 CRC、本批消費筆數、計價用的中價 `mark`（版本 6 起，共 40 B） | 每輪迴圈只套用最新一筆雙邊報價（SOR 報價是覆寫語意，且同一批之間不處理任何意圖，因此等價） |
| `STRATEGY_INPUT` | core | 原始意圖 + 來源 ring + 本輪 venue 健康 + 准入閘門結果；ring = `0xFFFF`（版本 8 起）表示沒有意圖，只有時間與健康 | 策略不確定性、跨 ring 順序、健康與 ARMED 狀態都變成資料 |
| `ORDER_EXEC_APPLIED` | core | 交易所回報 | 回報定序以 core 消費順序為準 |
| `CONTROL_APPLIED` / `CONTROL_IGNORED` | core | 控制指令（含來源 0=supervisor 1=ctrl 2=core 內部） | 是否套用取決於即時狀態，因此把「決定」記下來 |
| `RECON_REQUEST` / `RECON_ROW` / `RECON_END` | core | 對帳請求、ord-gw 轉送的交易所 Open Orders 列（含 venue；三方比對後）、結束標記 | 幽靈單 / 孤兒單判定可重播 |
| `DROP_COPY` | core | core 消費的交易所 drop-copy 成交（含 venue） | 重播與 core 崩潰恢復以同一規則重新套用（GW-01，組 C 決議 3） |
| `HW_PUBLISH` | core | core 發布或撤下的硬體規則（`HwPublish`：bank、版本、額度、觸發價、基底 clord；arm=0 表示重新同步） | 重播時重建 `HwCreditLedger` 的預留額度與實例（組 C 決策 6） |
| `HW_AUDIT` | core | core 從 `hwa` 稽核 Ring 消費的 64 B `HwAuditEvent`（`RULE_FIRED`/`RISK_BLOCKED`/`WATCHDOG_TRIP`/`BANK_COMMIT`/`KILL_ASSERTED`） | 重播時重新收編硬體單（`restore_order`）並套用額度轉移與收回（組 C 決策 6） |
| `ORDER_INTENT_WAL`、`STRATEGY_OUTPUT`、`RECONCILE_CORRECTION`、`ADOPT_ORDER` | core | 輸出 | replay 重新產生並逐位元組比對 |
| `GAP` | core | first / count / kinds | 明確缺口 |
| `CORE_STATE` | core（正常關機） | 部位、在途、動作數、重複 / 未知回報數、整體 OMS + SOR 狀態 CRC | replay 終點比對 |
| `MD_START` / `MD_A` / `MD_B` / `MD_POLL` / `MD_REQUEST` / `MD_SNAPSHOT_*` / `MD_STALLED` / `MD_SILENT` / `MD_PAUSED` / `MD_END` | md-gw | 原始封包與接收時間、仲裁 poll 時間、snapshot 補包片段、判定行情停滯或中斷的時間、發現自己被暫停過的時間 | 以相同程式碼（`capture::Market`）重建每一筆發布 |

時間：所有決策用的 `now` 都是該筆輸入紀錄的時間戳；`capture::Decisions` 內**不呼叫時鐘、不讀 SHM、不用亂數**。

---

## 六、離線確定性重播 {#replay}

```bash
llts_node supervisor --run-dir /tmp/run --duration-ms 3000 --replay   # 結束後自動重播
llts_node replay /tmp/run/capture-1                                   # 或事後重播
```

重播分三步：

1. **manifest**：版本與 capture id 必須相符。
2. **market/**：每個 `MD_START` 建立新的 `capture::Market(generation)`，依序套用所有輸入，重建每一筆發布；只保留 core 讀過的發布。
3. **journal/**：以全新的 `capture::Decisions` 依序套用輸入；每個 `MARKET_READ` 必須對應一筆重建的發布且 **CRC 與 `mark` 完全一致**、發布 id 單調遞增；每個輸入產生的輸出必須與下一筆（或數筆）紀錄**種類與位元組完全相同**；遇到第二個 `CORE_START` 時，以當時 live core 相同的 `restore()` 規則從前綴重建；最後 `CORE_STATE` 必須相等。

| 結果 | 結束碼 | 意義 |
| :--- | :-: | :--- |
| `OK` | 0 | 全部驗證，包含最終狀態 |
| `GAP` | 3 | 驗證到 `gap_first − 1`；之後不可稽核 |
| `INCOMPLETE` | 4 | 前綴驗證通過，但沒有 `CORE_STATE` 或 `MD_END`（節點沒有正常關機、或尾端缺失） |
| `MISSING` | 2 | 缺 manifest、`journal/` 或 `market/` |
| `VERSION` | 2 | capture / 分段格式版本或 capture id 不符 |
| `CORRUPT` | 2 | 缺段、亂序、中段損毀、未提交的尾端、無法解碼的紀錄 |
| `MISMATCH` | 2 | 重播與紀錄分歧（行情無法重建、輸出不同、最終狀態不同） |

### 非確定性來源檢查表

| 來源 | 處理 | 重播是否涵蓋 |
| :--- | :--- | :--- |
| 行情 A/B 線到達順序與遺失 | md-gw 依實際讀取順序記錄兩條線的封包與接收時間 | ✅（重建仲裁、補包、L3 簿與每筆發布） |
| 仲裁 gap 逾時 | 每次 poll 記錄時間 | ✅ |
| snapshot 補包 | 請求與回應片段都記錄；過期或殘缺片段以相同規則忽略 | ✅ |
| core 讀了哪些行情、何時讀 | `MARKET_READ` 發布 id + CRC + 時間 | ✅ |
| 跨 ring 消費順序（控制、回報、行情、兩個策略） | core 單一寫入者依實際處理順序寫入 | ✅ |
| 策略行為（亂數、時序、重啟） | 策略本身**不**重播；它的輸出（意圖）是 core 的輸入 | 只涵蓋其輸出 |
| 時鐘 | 每筆輸入帶 `now` | ✅ |
| venue session 健康、ARMED / 反壓閘門 | 每筆意圖記錄 `healthy` 與 `enabled` | ✅（作為資料） |
| ARM / DISARM / 對帳觸發 | 套用或忽略都記錄 | ✅（作為資料） |
| 交易所行為、ord-gw 編碼與 session | 不記錄原始線路位元組 | ❌（只以 core 收到的回報為準） |
| exchange-sim | 不重播 | ❌ |

只記「最新序號」並不足以宣稱確定性——若沒有接收時間、仲裁 poll 時間與 snapshot 片段，同一個序號在重播時會得到不同的簿；若沒有來源 ring 與閘門決策，同一串意圖會得到不同的路由與拒絕。

---

## 七、操作

| 選項 | 說明 |
| :--- | :--- |
| `--jtp-slots N` | WAL ring 大小（64 B slot，2 的冪次、≥ 256；frame 數 = N/2） |
| `--journal-delay-us N` | 故障注入：journald 每批（64 筆）後睡 N µs，模擬慢磁碟 |
| `--journal-stall-ms N` / `--journal-stall-at-ms T` | 故障注入：ARM 後 T ms 對 journald 送 SIGSTOP，N ms 後 SIGCONT（N > 2000 時看門狗會先 SIGKILL 並重啟） |
| `--journal-flood N` | 故障注入：journald 停止時灌入 N 筆 DISARM 指令，耗盡預留空間以產生 GAP |
| `--replay` | 關機後立即對本次 capture 執行離線重播並印出結果 |

`summary: journal …` 一行欄位：`enqueued / appended / durable / commits`（三種保證的實際筆數）、`lag_peak`、`alerts`、`cancel_only_events`、`recoveries`、`fault`、`gap_first / gap_count / gap_kinds`、`live_at_lock`（降級當下 core 在途單）、`flat_ns`（降級到 core 在途單歸零的時間）、`new_while_locked`（降級期間被路由的 NEW，必須為 0）、`core_live / venue_live`、`gate_blocked_new`。

告警處置建議：

- **`JOURNAL ALERT … cancel_only=0`**：磁碟或 journald 變慢。檢查 `commits` 增長、磁碟延遲；尚不影響交易。
- **`cancel_only=1 fault=0`**：自動撤單中；lag 排空後會自動對帳並請求 ARM。若遲遲不恢復，看 `venue_live` 與部位是否一致。
- **`fault=1`**：GAP、IO 錯誤或 capture 損壞。節點維持只撤單；用 `llts_node replay` 確認可稽核的前綴，對完外部部位後重啟節點。

---

## 八、驗證與實測

測試：`tests/test_journal_backpressure.cpp`（`ctest -R test_journal_backpressure`）。

| 測試 | 驗證內容 |
| :--- | :--- |
| `UnitProducerAlertsThenCancelOnlyAndBlocksAdmission` | 50 % 告警、准入預留、75 % 鎖存 CANCEL_ONLY 且非 fault |
| `UnitStaleJournaldLocksOnlyWithPendingRecords` | journald 停止且有待寫紀錄才降級 |
| `UnitFullRingNeverOverwritesAndPlacesExplicitGap` | 滿載不覆寫；GAP 恰好在第一個缺失序號；之後（含替換 core）不續寫 |
| `UnitConsumerReleasesSlotsOnlyAfterGroupCommit` | 未 commit 不釋放 slot |
| `UnitResumeAfterKillBetweenAppendAndRelease` / `…RefusesAnOverlapThatDiffersFromTheRing` | journald 崩潰恢復無洞無重複；重疊不一致則拒絕 |
| `UnitTornTailIsRepairedButMidLogDamageIsRefused` / `UnitScanRejectsMissingSegmentAndForeignFormat` | 尾端修補邊界、缺段、格式版本 |
| `NodeCleanRunReplaysDeterministicallyAndRejectsDamage` | 多程序實跑 → replay OK 且兩次重播結果相同；位元翻轉、缺段、缺目錄、版本、capture id、截斷 → 各自的拒絕碼 |
| `NodeStoppedJournaldGoesCancelOnlyFlattensAndRecovers` | journald 停 800 ms：告警 → CANCEL_ONLY → 撤單完成 → 恢復 ARM，replay OK |
| `NodeSlowJournaldNeverLosesRecords` | 慢 journald 反覆降級/恢復，無 GAP，replay OK |
| `NodeHungJournaldIsRestartedAndResumesWithoutHoles` | journald 停 3 s 被看門狗重啟，無洞，replay OK |
| `NodeExhaustedReserveIsAnExplicitGapAndStaysFlat` | 預留耗盡 → GAP、fault、在途歸零、replay 回報 GAP（結束碼 3） |
| `NodeKillNineChaosReplaysAcrossCoreAndMdRestarts` | 依序 `kill -9` 策略、core、md-gw、ord-gw、journald，replay OK（2 次 core 啟動、2 個 md generation） |

實測數據（Apple M3、本機、與其他工作負載共用）見[Phase 3 報告的後續變更節](/roadmap/phase-3#journal-backpressure)。

---

## 九、限制與未完成

- **持久化強度**：macOS 的 `fsync` 不保證寫透磁碟快取（需 `F_FULLFSYNC`）；本實作未使用。md-gw 的 `market/` 寫在 md-gw 熱執行緒上，因此**從不等磁碟**：換段只 `msync(MS_ASYNC)`（32 MB 分段），只在正常關機時 `msync + fsync` 全部分段，平時依賴 page cache——撐得過程序崩潰，撐不過主機斷電；core WAL 的 DURABLE 保證不涵蓋行情。
- **路由早於持久化**：NEW 在入列後即送出。主機斷電時最多遺失 `journal_lag` 筆已送出但未持久化的紀錄，需靠重啟後的對帳（孤兒單收養並撤單）收斂。
- **GAP 後不在程序內恢復**：需要操作員重啟並以外部資料確認部位；GAP 後若 core 再崩潰，core 的部位視為未知。
- **重播範圍**：策略、ord-gw、交易所不重播；重播驗證的是 core 的決策與 md-gw 的行情重建。替換 core 的還原規則（只還原委託、回報、對帳修正與策略狀態，不還原 SOR 報價與 armed）與 live 相同，replay 也照此重建。
- **跨 boot**：每次冷啟動一個新 capture；不再像舊版那樣在冷啟動時重播上一次的 journal（exchange-sim 也會重啟，沒有跨 boot 的在途單）。真實交易所環境需要的跨日／跨 boot 狀態承接屬於**規劃**。
- **資源**：replay 會把 core WAL 全部載入記憶體並保留 core 讀過的發布（每筆 256 B）；長時間 capture 需要串流化（規劃）。熱備 core 的狀態快照（`capture-<epoch>/snapshot/`，只保留 2 份）只用來加速熱備；replay 仍從頭重播，不讀快照。壓縮與保留期限屬於規劃。
- **反壓政策取捨**：持續過載時會在 CANCEL_ONLY 與 ARMED 之間反覆（每次都完整撤單、對帳），偏向安全而非可用性。
- **同時只支援單一商品與兩個 venue**（與節點本身相同）。
