# Phase 3 實作規格與 Apple M3 實測學習筆記

<div class="llts-badge-row">
  <span class="llts-badge">狀態：已完成 ✅</span>
  <span class="llts-badge">Apple M3 · ARM64 / ARMv8.6-A</span>
  <span class="llts-badge">10 程序 Stage 0–5 啟動 13–34 ms</span>
  <span class="llts-badge">100 次 Failover · 0 重複委託 · 0 雙主</span>
  <span class="llts-badge">跨程序 SHM 單向 P50 42 ns</span>
</div>

> **實測環境快照**：Apple M3（8 Cores = 4P + 4E, ARM64 / ARMv8.6-A, macOS Darwin 27.0.0）｜OS Page Size = **16,384 B**｜Cache Line = **128 B**｜`cntfrq_el0` 回報 **1 GHz**，但計數器實際每 **≈41.67 ns** 才跳一次｜Apple Clang（C++23, `-fno-exceptions -fno-rtti`）｜CMake + Ninja｜Release `-O3 -mcpu=native`

Phase 0–2 全部跑在單一程序內。Phase 3 把系統拆成 **10 個真實程序**，以共享記憶體互相溝通，並補上「多」：多條行情線（A/B）、多個策略、多個交易所閘道（OUCH + FIX 4.4）、多個核心節點（Primary / Hot-Standby）。本章記錄實作規格、故障注入驗證、M3 實測數據，以及這一階段抓到的 5 個真實 bug。

---

## 一、Phase 3 新增模組總覽

| 模組 | 檔案 | 職責 |
| :--- | :--- | :--- |
| **A/B 行情仲裁** | `include/llts/md/ab_feed_arbiter.hpp` | MoldUDP64 雙線依序號去重；單線缺口由另一線補齊；雙線同時缺口交給 Phase 2 `GapRecoveryManager` 走 Snapshot；統計每線勝率與領先時間；同序號異內容（FNV 雜湊）告警。 |
| **SHM 區段** | `include/llts/ipc/shm_region.hpp` | `shm_open` + Magic Ring 鏡像映射（先保留 2N `PROT_NONE`，再兩次 `MAP_FIXED` 映射同一偏移）；建立時預觸碰頁面；POSIX 名稱 31 字元限制檢查。 |
| **跨程序 Ring** | `include/llts/ipc/shm_ring.hpp` | `ShmSpscRing`（鏡像 / Padding 兩種模式）、`ShmSpmcRing`（seqlock 式字原子讀取 + 套圈偵測）、`ShmBytePipe`（模擬 TCP 位元組流）；控制區含 `SCHEMA_HASH`、`boot_epoch`、`producer_epoch`、`writing_idx`。 |
| **Supervisor 與工作程序** | `apps/llts_node.cpp`、`include/llts/supervisor/node_control.hpp` | `llts_node supervisor` 依 Stage 0–5 啟動 10 個 worker（journald / telemetryd / ctrl / exchange-sim / md-gw / ord-gw×2 / core / strategy×2）；`waitpid` 收屍、SHM 心跳看門狗、逐角色崩潰矩陣。 |
| **多策略核心** | `include/llts/core/multi_strategy_core.hpp` | 每策略預算（多空、單筆、名目、在途單數、訊息速率）+ 帳戶總限額；最壞在途曝險；跨策略 STP（`REJECT_INCOMING` / `CANCEL_RESTING`）；單策略批撤；`exec_id` 去重；Deficit Round Robin 公平排程。 |
| **FIX 4.4** | `include/llts/exec/fix_codec.hpp`、`fix_session.hpp` | tag=value 編解碼（BodyLength、CheckSum、4 位隱含小數定點價格，不用 `double`）；Session：Logon / Heartbeat / TestRequest / ResendRequest / PossDup 重送 / SequenceReset-GapFill / 重送逾時重請求 / 序號持久化。 |
| **閘道轉接與 SOR** | `include/llts/exec/venue_adapters.hpp`、`smart_order_router.hpp` | OUCH 與 FIX 轉接器輸出同一種 `ExecutionReport`；SOR 對可成交單依「含 taker fee 的有效價」掃各場，對被動單依 maker fee → 在途單數 → 延遲選場；不健康或報價過期的場不選。 |
| **FIX 交易所模擬** | `include/llts/sim/fix_venue_simulator.hpp` | 在 Phase 1 撮合引擎前面加一個 FIX acceptor session，把 OUCH 回報轉成 35=8 / 35=9。 |
| **HA Fencing** | `include/llts/ha/ha_fencing.hpp` | `HaControlBlock`（`fencing_epoch` CAS、`primary_owner = epoch<<32 \| pid`、`primary_hb_ns`、`gate_fenced`）；`HaNode` 選主 / 接手 / 降級；閘道端 `FencingGate::admit(epoch)`。委託 `seq = epoch<<40 \| local_seq`。 |

Schema 新增 `RejectReason::{SELF_TRADE, THROTTLED, STRATEGY_FAULTED, FENCED, NO_ROUTE}` 與 `ControlCmdType::{STRATEGY_FAULTED, MASS_CANCEL_STRATEGY, RECONCILE_REQUEST, CORE_FAILOVER}`，由 `schema/canonical_events.yaml` 重新產生 C++ / Python，`SCHEMA_HASH = 0x9EE341A8130E9FAB`（組 C 原生 REPLACE 後為 `0xDD8FB5DC034BDAFD`）。

---

## 二、多程序拓撲

```text
                    ┌──────────────── llts_node supervisor ────────────────┐
                    │ Stage 0–5 · waitpid · heartbeat watchdog · crash matrix│
                    └──────────────────────────┬───────────────────────────┘
                                               │ NodeControl (SHM)
  exchange-sim ──mdA/mdB byte pipes──▶ md-gw ──mkt (SPMC, Book5 256B)──▶ strategy0 / strategy1
       ▲  ▲                                                  │ in# (SPSC)
       │  │ vi#/vo# byte pipes                               ▼
       │  └────────── ord-gw0 (OUCH) ◀──or0── core ◀─────── intents
       └───────────── ord-gw1 (FIX)  ◀──or1──  │  ──fl#──▶ fills to strategies
                          │ ex# (SPSC)          │ jtp (SPSC) ──▶ journald (mmap journal)
                          └────────────────────▶│
  ctrl ──cc──▶ core      telemetryd (reads NodeControl)
```

- 每條 Ring 都由 supervisor 在 Stage 0 建立，寫入 `SCHEMA_HASH` 與 `boot_epoch`，最後才 `release` 存入 magic。子程序掛載時 magic、SCHEMA_HASH、Ring 類型、鏡像旗標任一不符就拒絕掛載。
- 所有程序共用 `sup::xproc_now_ns()`：直接讀 `cntvct_el0` 並以 `cntfrq` 換算，跨程序可比，量測單向延遲不需同步時鐘。

### 2.1 Stage 0 → 5（依網站規格的順序）

| Stage | 內容 | 交易狀態 |
| :-: | :--- | :-: |
| 0 | 遞增 `boot_epoch`（檔案持久化）、建立 21 個 SHM 物件、預觸碰頁面 | LOCKED |
| 1 | journald / telemetryd / ctrl READY（exchange-sim 一併啟動） | LOCKED |
| 2 | core 等 journal tap 排空後掃描 journal 重播（WAL、成交、對帳修正、控制指令） | LOCKED |
| 3 | md-gw `BOOK_SYNCED`；ord-gw0 (OUCH) / ord-gw1 (FIX) Session ACTIVE，出口閘門 CANCEL_ONLY | LOCKED |
| 4 | core 向每個 ord-gw 要在途單快照，三方對帳：幽靈單強制結案、孤兒單收養並撤單 | LOCKED |
| 5 | 策略預熱 READY → 進入 Stage 5（仍 LOCKED）→ `ARM_TRADING` 經 ctrl → core | **ARMED** |

> 任務說明中的階段順序與網站規格略有不同；本實作依網站 `architecture/process-lifecycle` 的定義（Stage 2 核心重播、3 閘道、4 對帳、5 策略 + ARM）。測試會監看整個開機過程，驗證 Stage 5 之前從未出現 ARMED。

### 2.2 崩潰矩陣（全部由 `test_supervisor_multiprocess` 實際 `kill -9` 驗證）

| 崩潰程序 | 隔離動作 | 恢復 |
| :--- | :--- | :--- |
| strategy | core 對**該策略**批撤所有在途單（`STRATEGY_FAULTED`），其他策略不受影響；該策略 intent ring `producer_epoch++` | 重啟 → 等批撤全部確認 → 只對它重新 ARM |
| core | 立即 `TRADING=LOCKED`（ord-gw 變 cancel-only），**ord-gw Session 不斷線**；core 輸出 ring `producer_epoch++` | 重啟 → Stage 2 重播 → Stage 4 用仍在線的 ord-gw 對帳 → 重新 ARM |
| md-gw | 行情 SPMC `producer_epoch++`，策略 / core 重新同步游標 | 重啟 → Snapshot 建簿 → `BOOK_SYNCED` |
| ord-gw | 該場 Session 標記離線、SOR 不再選它 | 重啟 → 從 SHM 恢復 FIX 序號續接同一 Session（不重置）→ core 對該場對帳 |
| journald / telemetryd / ctrl | 對應 ring 回收 | 重啟，交易維持 ARMED |
| 任一程序卡死（SIGSTOP） | 心跳逾時（策略 250 ms、其他 2 s）→ `SIGKILL` → 走上面的崩潰路徑 | 同上 |

---

## 三、關鍵設計

### 3.1 A/B 仲裁

- `next_seq` 之前的封包（重複）直接丟棄；正好是 `next_seq` 就轉發，接著把暫存區中已能接上的封包一起送出。
- 超前的封包放進有界暫存（預設 128 個）。缺口在 **另一條線也已越過缺口 + 50 µs 寬限**，或 **1 ms 逾時** 後才宣告；宣告後交給 `GapRecoveryManager` 走 Snapshot。
- 同一序號的兩個副本內容不同（同序異文）時計數告警，以先到者為準。
- 每線統計：封包數、勝出次數、補洞次數、領先另一線的平均時間。

### 3.2 SHM Ring 的半寫防護

```text
producer: claim(n slots) → 寫 payload → release-store write_idx     (commit 點)
consumer: acquire-load write_idx → 只讀 [read_idx, write_idx)
crash:    supervisor waitpid 確認死亡 → recover_after_producer_crash():
          state=FAULTED → 清除所有空閒槽（含可能半寫的 frame）→ producer_epoch++ → state=INIT
zombie:   仍持有舊 epoch 的 handle 在 claim 時被拒（fenced_writes++）
```

256B `MarketBook5Snapshot` 佔 4 個 64B 槽。鏡像模式下跨越尾端的 frame 直接從第二段映射連續讀出（零拷貝）；Padding 模式則在尾端寫 `FLAG_PADDING` 填充事件。SPMC 廣播用逐字原子讀 + 事後檢查 `writing_idx` 判斷是否被套圈，慢消費者只會拿到 `OVERRUN` 再 `resync`，不會讀到撕裂資料。

### 3.3 多策略核心與 STP

- 送單檢查順序：armed → 策略狀態 → 數量 / 價格 → 重複 ClOrdID → 名目（`__int128`）→ 在途單數 → **策略與帳戶兩層**最壞在途曝險 → 策略限速 → 跨策略 STP。
- STP 對帳戶在同商品反向、未進入 `PENDING_CANCEL` 的掛單比價。`REJECT_INCOMING` 直接拒新單；`CANCEL_RESTING` 先送出撤掉交叉掛單，再放行新單（動作順序有測試釘住）。
- 曝險只在終態回報（成交 / 撤單確認 / 拒絕）時釋放：「已送撤單」不等於「已撤」。
- 公平性：Deficit Round Robin，每輪每策略最多取 quantum 筆，起點輪轉。

### 3.4 FIX 4.4

- 價格一律用 4 位隱含小數的 `int64`（`100.2500` ↔ `1002500`），解析拒絕超過 4 位小數與溢位。
- Session：收到序號跳號就丟棄該訊息並送 `ResendRequest(next_in, 0)`；對方的 ResendRequest 用儲存區重送（`PossDupFlag=Y` + `OrigSendingTime`），已被覆蓋的或管理訊息改送 `SequenceReset-GapFill`。**委託連線後來改為一律不重送訂單**，見[委託連線斷線與自動重新登入](/specs/core-modules#session-relogin)。
- **新增重送逾時**：ResendRequest 本身或重送內容也可能遺失；`resend_timeout_ns` 內 `next_in` 沒前進就重新請求。
- **先交付、再推進序號**：應用訊息先交給上層（推進 core 的回報 ring），之後才 `++next_in` 並寫回 SHM。中間被殺 → 重啟後序號仍停在該訊息 → 對方重送 → core 用 `exec_id` 去重。
- FIX ord-gw 讀取 venue 位元組流時「先消費、再處理」：唯一的持久游標是 Session 的 `next_in`，在途中遺失的訊息一律靠 FIX 重送補回。

### 3.5 HA Fencing

1. Standby 看到 Primary 心跳超過 timeout → `CAS(fencing_epoch, e, e+1)`。
2. 新 Primary 等閘道公布 `gate_fenced ≥ e+1`。閘道每輪處理前先讀目前 epoch，之後 `admit()` 一律拒絕更舊的 epoch，因此公布之後舊 epoch 的委託再也進不了線路。
3. 新 Primary 讀完閘道的「已接受」日誌，只送出還沒被接受的 intent。

被 SIGSTOP 暫停的舊 Primary 醒來時，在下一次心跳檢查前仍以為自己是主，會用舊 epoch 送出一批單。這正是閘道 fence 要擋下的情況（下面的實測中擋下了 21,603 筆）。

::: tip 組 C 決議 5：已整合進 `llts_node`
上述 harness 的 `HaNode` / `FencingGate` 已接進多程序節點：slot 10 的熱備 core 以快照 + WAL + journald 複寫保持同步，主 core 心跳停止 500 ms 後取得新 epoch、同主機 `SIGKILL` 舊主，等 supervisor fence ring 與兩個 `ord-gw` 公布 `gw_fenced_epoch` 後才接手。節點內不採用第 3 步的「閘道已接受日誌」，改由 Stage 4 三方對帳收斂。詳見[核心子系統規格 SUP-04](/specs/core-modules)。
:::

---

## 四、測試矩陣（Debug ASan+UBSan / TSan `halt_on_error=1` / Release 三種組態全綠）

| 測試 | 內容 | 結果 |
| :--- | :--- | :--- |
| `test_ab_arbiter` | 雙線相同；單線 1% 丟包；雙線獨立丟包 + 亂序；雙缺口 → Snapshot → 與交易所真實簿比對；B 線全死；同序異文；畸形封包 | 單線 1%：121,726 訊息 **0 缺口**（A 線掉 1,096 包、由 B 補 8,915 訊息）。獨立丟包 3 組 seed：宣告遺失數 **恰等於** 兩線同時遺失數（10/8/14）。雙缺口 53 次 → 53 次 Snapshot → 前五檔雜湊與真實簿一致 |
| `test_shm_ipc` | 跨程序 SPSC（鏡像 / Padding）、SPMC 3 消費者（1 慢）、120 輪 `kill -9` 半寫、zombie fencing、byte pipe、雙執行緒 TSan | 100 萬事件跨程序 0 錯，69 個 256B frame 跨尾端；慢消費者 1 次 OVERRUN、0 撕裂；120 輪 kill -9 抓到 76–120 個未提交區半寫 frame，**消費端可見 0**，epoch 精確到 121 |
| `test_fix_protocol` | 往返 + 獨立 CheckSum / BodyLength 驗算；**100 萬組** fuzz（位元翻轉 / 截斷 / 插入 / 刪除 / 亂碼）；隨機 TCP 切片；0.2% 雙向遺失；重啟續號；重啟遺失出站儲存 → GapFill；TestRequest 逾時；FIX 場 vs OUCH 場等價 | Fuzz：OK 166,373 / 需更多資料 311,788 / 拒絕 521,839，0 崩潰，每筆 OK 都重驗 checksum。遺失測試 20,000×2 訊息 **恰好一次、按序**。FIX 與 OUCH 場 4,475 筆回報逐筆相同 |
| `test_multi_strategy_sor` | 預算與帳戶上限、STP 兩種政策（含同策略）、單策略批撤（部位保留、曝險確認後才釋放）、限速、`exec_id` 去重、撤單 vs 成交競態、20 萬步隨機不變量、DRR、SOR | 隨機 20 萬步：接受 17,521、STP 拒 5,074、風控拒 1,123、去重 6,351，**不變量違反 0** |
| `test_ha_failover` | 2 個 core 程序 + 閘道 + 策略；**100 次**注入（50 次 SIGKILL、50 次 SIGSTOP） | Release：72,977 筆 intent，**重複 0、遺失 0、epoch 倒退 0**，閘道擋下舊 epoch 委託 21,603 筆。Debug：100 次、擋下 31,780 筆、最終 epoch 109（8 次雙接手被 CAS + fence 吸收） |
| `test_supervisor_multiprocess` | 啟動真實 `llts_node`；監看 Stage；依序 kill -9 strategy0 / core / md-gw / FIX ord-gw / journald / telemetryd / ctrl，SIGSTOP strategy1；quiesce | 見下節 |

### 4.1 Supervisor 端到端（Release 實測）

| 事件 | 結果 |
| :--- | :--- |
| 開機 Stage 0 → 5 | 26–57 ms；Stage 5 前 ARMED 次數 0 |
| kill -9 strategy0 | 3.7–5.0 ms 重啟 READY；core 只批撤 strategy0；strategy1 持續交易；批撤確認後重新 ARM |
| kill -9 core | 5.8–10 ms 重啟 READY，重播 ~900 筆 journal，**兩個 ord-gw 的 logon 次數不變**（Session 沒斷） |
| kill -9 md-gw | 4.8–7.6 ms 重啟並 `BOOK_SYNCED` |
| kill -9 FIX ord-gw | 2.9–6.4 ms 重啟；以持久化序號續接（例：崩潰前 out seq 222 → 重新 logon 於 247） |
| kill -9 journald / telemetryd / ctrl | 2.5–7.4 ms 重啟，交易維持 ARMED |
| SIGSTOP strategy1 | 253–256 ms 偵測到（看門狗 250 ms）並 kill + 批撤 + 重啟 |
| quiesce | 0 在途單；**core 帳本部位 == 交易所淨成交**（例：−213 == −213）；交易所端重複委託 0 |

---

## 五、Apple M3 實測（`./build-release/bench_phase3`，3–4 次執行的範圍）

### 5.1 A/B 仲裁（單程序，每收到 1 包，7 次取中位數）

| 情境 | 每包耗時 |
| :--- | :--- |
| 雙線乾淨（20 萬包 × 2 線） | **20.8–21.9 ns** |
| 每線 1% 獨立丟包 | **20.8–21.2 ns** |

### 5.2 跨程序 SHM SPSC Ring

| 量測 | 64B frame | 256B frame |
| :--- | :--- | :--- |
| 單向延遲（50 萬/s 節流，29 萬樣本） P50 | **42 ns** | **83 ns** |
| P99 | 42–84 ns | 84–125 ns |
| P99.9 | 83–2,959 ns | 125–1,291 ns |
| max | 34–48 µs | 17–38 µs |
| 吞吐（不節流，每次執行 3 輪取中位數） | **61–317 M events/s**（各次差異大） | **30.2–31.4 M events/s（7.7–8.0 GB/s）** |

> 單向延遲是兩個程序各讀一次同一個計數器相減，計數器每 41.67 ns 才跳一次，所以 42 / 83 ns 其實是「1 個 / 2 個刻度」。64B 吞吐在 61–317 M/s 之間大幅擺動：生產者與消費者被排到同一個 P-cluster 或跨到 E-core 會差到 5 倍，macOS 無法綁核，只能如實列出範圍。

### 5.3 FIX 4.4 vs OUCH（NewOrder，ns/op，7 × 20 萬次取中位數；解碼輪流讀 1,024 個不同訊息）

| | 編碼 | 解碼 | 線上大小 |
| :--- | :--- | :--- | :--- |
| FIX 4.4 | **42.8–46.8 ns** | **83.8–87.4 ns**（含 2 次欄位查找） | 130 B |
| OUCH | **1.7 ns** | **1.1 ns** | 44 B |

FIX 編碼約慢 25×、解碼約慢 80×，主因是十進位文字轉換、逐欄位掃描 SOH 與 checksum 加總。

### 5.4 HA Failover（2 個 core 程序，40 次 / 組）

| 心跳 timeout | 故障 → 新 epoch CAS | 故障 → 第一筆新 epoch 委託被閘道接受 | 重複 / 遺失 |
| :--- | :--- | :--- | :--- |
| 2 ms | P50 2.00 / P99 2.00 / max 2.01 ms | P50 2.00 / P99 2.00–2.01 / max 2.00–3.44 ms | 0 / 0 |
| 5 ms | P50 4.99–5.00 / max 5.00 ms | P50 5.00 / max 5.00–5.01 ms | 0 / 0 |

Failover 時間幾乎等於心跳 timeout：偵測之後的 CAS、等閘道 fence、讀已接受日誌、補送，全部加起來不到 0.1 ms。要更快只能縮短 timeout，代價是排程抖動造成的誤判（誤判本身是安全的，fence 會吸收）。

### 5.5 完整 10 程序節點 Tick-to-Trade（md-gw 收到行情 → ord-gw 送出委託，約 6 秒）

| 模式 | 開機 | OUCH P50 / P99 / P99.9 | FIX P50 / P99 / P99.9 |
| :--- | :--- | :--- | :--- |
| 預設（idle 時 sleep 20 µs） | 12.9–33.8 ms | 44.0–44.5 µs / 84.5–86.0 µs / 94–118 µs | 43.5–44.5 µs / 84.5–86.0 µs / 95–107 µs |
| `--spin`（熱路徑 7 程序忙等） | 15.3–19.2 ms | **2.13–2.18 µs** / 0.60–1.48 ms / 3.9–4.7 ms | **2.45–2.46 µs** / 0.84–0.97 ms / 3.4–5.6 ms |

> 誠實解讀：
> - 預設模式的 ~44 µs P50 幾乎全是 idle sleep（每跳 3 個程序就可能各睡一次 20 µs），不代表管線本身的成本。
> - `--spin` 的 P50 ~2.1 µs 才接近「跨 4 個程序、3 次 SHM 交接 + 風控 + SOR + 編碼」的真實成本。但 P99 落在毫秒級：7 個忙等程序跑在 4P+4E 的 8 核上，macOS 會搶佔或把它們搬到 E-core，且無法綁核或隔離核心。
> - 在此 Phase 我們把 journald / telemetryd / ctrl 改回不忙等（10 → 7 個忙等程序），OUCH P99.9 從改動前單次量到的 12.7 ms 降到 3.9–4.7 ms。尾延遲留給 Phase 4（Linux `isolcpus` / 綁核）處理。

---

## 六、這一階段抓到的 5 個真實 bug

1. **線上對帳把「請求之後才送出」的單誤判成幽靈單。** FIX ord-gw 重啟後，core 在 **ARMED 狀態**對該場做對帳。core 送出 RECONCILE_REQUEST 之後才 dispatch 的委託排在同一條 ring 的請求後面，閘道的快照不可能包含它們，卻被 `finish_recon` 當成幽靈單強制結案；之後它們在交易所成交，回報打到已終態的單被忽略，帳本少了部位（Debug 下約 1/3 機率出現 core 25 vs 交易所 27）。修正：在送出請求那一刻快照候選集合，只有候選才可能是幽靈單。
2. **FIX Session 在序號持久化之後才交付訊息。** 兩步之間被 kill → 序號已前進，訊息卻沒交付 → 成交永久遺失。改為先交付再持久化，並讓 ord-gw 以 FIX 重送補洞。
3. **ResendRequest 本身遺失會讓 Session 永遠卡住**（`resend_pending_` 一直為真）。加入重送逾時後重新請求。
4. **`primary_pid` 會被較早 epoch 的慢速失敗者覆寫。** A 贏得 CAS 之後還沒寫 pid 就被拖慢（ASan），B 看到心跳仍舊過期而接手下一個 epoch。A 醒來後把 `primary_pid` 改回自己，chaos 驅動於是 SIGSTOP 了錯誤的程序。委託本身沒有錯（fence 正確），但「誰是主」的觀測錯了。改為單一原子字 `primary_owner = epoch<<32 | pid`，只會單調前進。
5. **Supervisor 先 ARM 才標記 Stage 5。** 有一小段時間外部看到「Stage 4 + ARMED」，被測試的開機監看抓到。改為先進入 Stage 5（LOCKED），ARM 是 Stage 5 的最後一步。

另有兩個「量測 / 測試陷阱」：
- **SPSC 跨尾端測試從沒跨過尾端**：4 小 1 大的 frame 循環剛好 8 槽，整除 4,096 槽 Ring，256B frame 永遠對齊，不會跨過尾端。改成 10 槽循環。
- **OUCH 解碼 0.5 ns**：迴圈每次解碼同一個 buffer，編譯器把它提到迴圈外。改成輪流解 1,024 個不同訊息，得到 1.1 ns。

---

## 七、對照路線圖驗收門檻

| 門檻（`/roadmap/phases`） | 結果 | 狀態 |
| :--- | :--- | :-: |
| 單線 1% 丟包下 A/B 仲裁後漏包 < 0.01%（或零缺口） | 零缺口（121,726 訊息、A 線丟 1,096 包） | ✅ |
| 100 次 Failover 0 雙主 | 100 次（Release / Debug / TSan 各一輪）：重複委託 0、epoch 倒退 0 | ✅ |
| 殺死 1 策略立即批撤殘單且不拖垮他策略 | 批撤只影響該策略、其他策略持續成交。**Phase 4 補量**（`--strategy-kill-drill 10`）：預設模式他策略 P99 **+0.6% / −1.2%**（OUCH / FIX）✅；`--spin` 模式 P50 不變，但 P99 +84% / +50%（macOS 無法綁核，被殺策略重啟時搶 CPU）❌ | ✅ 預設 / ⚠️ spin |
| 開迴路 50 萬筆/s 連跑 10 分鐘 0 未解釋遺失 | **Phase 4 補量**：600 秒產生 305,433,002 筆（**50.9 萬筆/s**），A/B 各丟 1%；轉發 + 宣告缺口 + Snapshot 跳過逐筆閉合，**未解釋遺失 0**。開迴路延遲 P50 1.0 µs / P99 29.6 µs / P99.9 479 µs，但 max 62 ms（macOS 排程） | ✅ |
| 1,000 次急停鎖出口 P99 ≤ 1 ms | **Phase 4 補量**（`--kill-drill 1000`，ctrl 路徑與帶外閘門交替）：預設模式 **P99 64.5 µs** ✅、0 逾時；`--spin` 模式 P50 0.9 µs 但 P99 1.53 ms ❌（忙等程序多於 P-core） | ✅ 預設 / ⚠️ spin |

> 原本標 ⏳ 的「50 萬筆/s × 10 分鐘」與「1,000 次急停」，以及「他策略 P99 劣化」，已於 [Phase 4 報告第三節](/roadmap/phase-4) 以開迴路壓測補量。

---

## 八、已知限制

- 模擬環境限制：行情 A/B 是兩條 SHM 位元組管道，不是真正的 multicast；ord-gw 與交易所之間是 SHM byte pipe，不是 TCP。
- macOS 無法綁核 / 隔離核心，`--spin` 尾延遲受排程影響很大（見 5.5）。
- HA 是兩個 core 程序在同一台機器上、共用一塊 SHM 控制區，沒有跨機器的網路分割情境。
- ~~`GwOrderView` 是只插入不刪除的表~~：Phase 4 已改為終態單 2 秒後以 backward-shift 刪除，10 分鐘 soak 不會溢位。
- FIX Session 只實作本系統需要的子集（無加密、無 Reject 細節處理、無 Logout 協商的完整邊界情況）。

---

## 九、如何重現

```bash
cmake -S . -B build-release -G Ninja -DCMAKE_BUILD_TYPE=Release && cmake --build build-release
ctest --test-dir build-release --output-on-failure          # 19/19
./build-release/bench_phase3                                 # 本章所有數字
./build-release/llts_node supervisor --duration-ms 5000      # 跑一個完整節點（加 --spin / --chaos）
LLTS_HA_FAILOVERS=300 ./build-release/test_ha_failover       # 加大 failover 次數
```

---

## 十、後續變更：Core WAL 反壓與混合 Journaling {#journal-backpressure}

本節記錄 Phase 6 之後對多程序節點持久化路徑的修改；設計與契約見[核心 WAL 反壓、混合 Journaling 與離線重播](/specs/journal-backpressure)。上文第二節的拓撲圖與 Stage 2 描述是當時（Phase 3）的實作。

**改了什麼**

- 舊版 core 在 `jtp` 滿時以 `push_blocking` **無界自旋**：journald 一停，core 連撤單與回報都停。現在 core 只嘗試一次；lag ≥ 50 % 告警、≥ 75 % 或 journald 停止時自行鎖為 `CANCEL_ONLY`（撤單、回報照常）；真的滿了寫入 `GAP` 標記並鎖存 fault。
- journald 只在 group commit（`msync` + `fsync`）後才前移 ring 讀指標；被殺後逐位元組比對「已附加未釋放」的紀錄再續寫。
- 行情改由 md-gw 自行記錄原始 A/B 輸入；core WAL 只記實際套用的發布序號與 CRC，外加時間、來源 ring、venue 健康、准入決策、控制與對帳輸入。`llts_node replay` 以相同程式碼（`capture::Market`、`capture::Decisions`）逐筆重建與比對。
- 每次冷啟動一個新的 `capture-<boot_epoch>/`；舊版「冷啟動時重播上一次 journal」移除（exchange-sim 同時重啟，沒有跨 boot 的在途單）。

**驗證（2026-12-20，Apple M3，與其他工作區共用機器）**

| 組態 | 結果 |
| :--- | :--- |
| Release `ctest`（33 項，含新 `test_journal_backpressure_unit/node`） | 33/33 通過；最終版本 `-j2` 重跑 32/33：`test_shm_ipc`（未修改的 ring 測試）在 load average 40–70 下失敗一次，單獨連跑 3 次皆通過 |
| TSan（`halt_on_error=1`）：journal_backpressure unit/node、supervisor_multiprocess、node_drills、chaos suite、persistence、crash_recovery、shm_ipc、concurrency | 9/9 通過 |
| Debug（ASan + UBSan）`ctest -j4`（中間版本） | 30/33；`test_shm_ipc` 的 SPMC 慢消費者案例與 chaos S15（SPMC overrun 時序）在 `-j4` + 機器高負載下失敗，單獨重跑通過；兩者皆為未修改的程序內 ring 測試。修正測試斷言後最終版本 `test_journal_backpressure` 單獨重跑 15/15 |
| 新測試 Release | 15/15：clean run replay OK（含兩次重播結果一致）、8 種損壞各自拒絕、journald 停 800 ms 降級並恢復、慢 journald 反覆降級無 GAP、停 3 s 被看門狗重啟無洞、預留耗盡 → GAP 且在途歸零、`kill -9` chaos replay OK（2 次 core 啟動、2 個 md generation） |

**熱路徑成本（`./build-release/bench_journal_wal`，中位數）**

| 項目 | 成本 |
| :--- | :--- |
| `ShmSpscRing::try_push` 128 B frame（舊 `push_blocking` 有空位時的成本） | 12.3 ns |
| `Producer::put`（同上 + gap 鎖存分支 + frame 組裝；含量測迴圈的空位檢查） | 19.6 ns |
| `Producer::check`（每輪 core 迴圈一次） | 4.1 ns |
| journald 落盤（append + group commit `msync`+`fsync`，獨立程序） | 約 249 萬筆/s、3,011 次 commit/s |
| ord-gw 出口閘門 | 每筆 NEW 多兩個原子讀（`journal_cancel_only`、`journal_fault`） |

core 每輪迴圈的行情只記錄**最新一筆**被套用的雙邊報價（等價，見規格），1.5 秒 Debug 實跑中 84,834 筆讀取合併為 38,143 筆 WAL 紀錄。

端到端（`--md-rate 100000 --quote-interval-us 2000 --duration-ms 3000`，與 `origin/main` 交替各 3 次）的 OUCH T2T 與開迴路行情延遲**這次無法得出結論**：量測時機器 load average 60–90（8 核，另有多個工作區在跑測試），兩個版本的 generator lag 都達 100–150 ms、P99 在 2 ms–117 ms 之間亂跳。第一輪在較低負載下 md-gw 每次換段同步 `msync`+`fsync` 造成行情延遲明顯變差，已改為 md-gw 換段只 `MS_ASYNC`、正常關機才 `fsync`（見規格「限制」）。需在安靜的機器上重測。
