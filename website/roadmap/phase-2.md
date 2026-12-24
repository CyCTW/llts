# Phase 2 實作規格與 Apple M3 實測學習筆記

<div class="llts-badge-row">
  <span class="llts-badge">狀態：已完成 ✅</span>
  <span class="llts-badge">Apple M3 · ARM64 / ARMv8.6-A</span>
  <span class="llts-badge">7 項同步風控 平均 6.13 ns</span>
  <span class="llts-badge">1,000 次 kill -9 · 0 重複新單 · 0 錯帳</span>
  <span class="llts-badge">Warm Restart 59.5 ms</span>
</div>

> **實測環境快照**：Apple M3（8 Cores, ARM64 / ARMv8.6-A, macOS Darwin 27.0.0）｜OS Page Size = **16,384 B**｜Cache Line = **128 B**｜`cntfrq_el0` 回報 **1 GHz**，但計數器實際每 **≈41.67 ns** 才跳一次（24 MHz 更新、縮放成 1 GHz 刻度）｜Apple Clang（C++23, `-fno-exceptions -fno-rtti`）｜CMake + Ninja｜Release `-O3 -mcpu=native`

本章整理 **Phase 2（生產級同步風控、多層 Kill Switch、非阻塞 RCU 控制面、`mmap` 分段持久化、行情斷線補包與崩潰三方對帳復原）** 的實作規格、關鍵資料結構、故障注入驗證，以及 Apple M3 實測數據，也記下實作過程中抓到的三個量測與並行陷阱。

---

## 一、Phase 2 新增模組總覽

| 模組 | 檔案 | 職責 |
| :--- | :--- | :--- |
| **Tier 1 同步風控** | `include/llts/risk/inline_pretrade_risk.hpp` | 以稠密 `instrument_id` 直接索引 `alignas(128) InstrumentRiskSlot` 陣列，單次呼叫完成 7 項檢查，違規原因以 `RiskRejectMask` 位元遮罩彙總；執行期零動態配置。 |
| **Tier 2 盤中監控** | `include/llts/risk/intraday_monitor.hpp` | 已實現/未實現 MtM PnL、盤中最大回撤、OTR、連續拒單、最老未確認在途單齡；超限時輸出建議處置 `EscalationAction`。 |
| **多層 Kill Switch** | `include/llts/risk/kill_switch.hpp` | Strategy / Instrument / Account Kill，全域 `LOCKED_STARTUP → ACTIVE → L1 Reduce-Only → L2 Hard Flatten → L3 OOB Disconnect`，Dead-man 看門狗觸發交易所端 COD。 |
| **離散控制指令軌** | `include/llts/control/control_plane.hpp` | `SpscRingBuffer<ControlRequest>` + `cmd_id` 冪等快取 + `expected_version` 樂觀版本檢核，於事件邊界套用並輸出 `ControlAppliedRecord`。 |
| **RCU 參數表軌** | `include/llts/control/rcu_param_store.hpp` | 多槽（預設 4 槽）Epoch/QSBR 無鎖參數發布，`release` 切換指標、快路徑 `acquire` 讀取。 |
| **`mmap` 分段 Journal** | `include/llts/persistence/mmap_segmented_journal.hpp` | 預分配分段檔、硬體/軟體 CRC32C、commit 標記、`AsyncMmap` / `StrictWal` 兩種耐久模式、尾筆與中段損壞分流。 |
| **Snapshot** | `include/llts/persistence/snapshot_manager.hpp` | 一致切點全狀態快照（水位、委託簿、在途單、持倉帳本、參數版本、Kill 狀態），`tmp → fsync → rename` 原子替換。 |
| **行情補包** | `include/llts/md/gap_recovery_manager.hpp` | MoldUDP64 斷號偵測 → `RECOVERING` 封鎖風控 → 有界緩存 → Snapshot `S` 接合 → 套用 `seq ≥ S+1` → `BOOK_VALID`。 |
| **三方對帳** | `include/llts/persistence/reconciler.hpp` | Warm Restart：Snapshot + Journal 重播（封鎖對外送單）→ 本地 OMS × 交易所 Open Orders × Drop Copy 三方比對。 |
| **模擬交易所擴充** | `include/llts/sim/exchange_simulator.hpp` | 新增 L3 Snapshot 查詢、Open Orders 查詢、Drop Copy 獨立成交副本、Cancel-on-Disconnect。撤單或改單被拒時，Drop Copy 記為 `CANCEL_REJECTED`，原單仍然有效。新單因 ID 與在場委託重複而被拒時，不寫入 Drop Copy（紀錄只以 ID 辨識委託，寫成 `REJECTED` 會讓有效的原單看似結束）；送單端仍在自己的 session 收到 `REJECTED`。 |

---

## 二、Tier 1 同步風控：記憶體佈局與 7 項檢查

### 2.1 `InstrumentRiskSlot` 佈局

```text
slots_[instrument_id]   (alignas(128)，直接索引，無雜湊、無指標追逐)
┌─ Cache line 0：熱可變狀態 ───────────────────────────────────────────┐
│ gate_state | md_state | stp_enabled | atomic_replace                  │
│ confirmed_pos | pending_buy | pending_sell                            │
│ hw_reserved_buy | hw_reserved_sell | ref_price_ticks | last_md_ts_ns  │
│ best_own_bid[acct] | best_own_ask[acct] | own_bid/ask_count[acct]     │
├─ Cache line 1：設定限額（控制面寫入，快路徑唯讀）──────────────────────┤
│ lower/upper_limit | max_collar_bps/ticks | max_order_qty              │
│ max_order_notional | max_long_pos | max_short_pos | max_md_age_ns     │
└──────────────────────────────────────────────────────────────────────┘
帳戶/策略閘門：獨立小陣列 account_gates_[] / strategy_gates_[]；全域閘門單一欄位 global_gate_
```

### 2.2 7 項檢查

| # | 檢查 | 規則 | Reject bit |
| :-: | :--- | :--- | :--- |
| 1 | **四級 Kill / Halt 閘門** | 有效閘門 = max(全域, 帳戶, 策略, 商品)。`HALTED` 全擋；`REDUCE_ONLY` 只放行撤單與「嚴格縮小 \|淨部位\| 且即使所有在途同向單全部成交也不穿零」的減倉單。 | `kRiskRejectHalted` / `kRiskRejectReduceOnly` |
| 2 | **Fat-Finger Price Collar** | 價格須落在漲跌停帶內，且與最新參考價（Mid 或 Last Trade）偏離不超過 `max_collar_bps` 與 `max_collar_ticks`。 | `kRiskRejectPriceCollar` |
| 3 | **單筆數量 / 名目** | `qty ≤ max_order_qty`；`price × qty` 用 `__int128` 計算後與上限比較，64 位元乘法溢位繞成負數的漏洞不存在。 | `kRiskRejectOrderSizeOrNotional` |
| 4 | **最壞在途曝險** | 見下方公式（含 FPGA 預留與非原子改單雙成交）。 | `kRiskRejectPositionLimit` |
| 5 | **訊息節流** | 整數 ns Token Bucket（無除法）。新單/改單一桶，**撤單獨立一桶**，急停撤單不會被一般限流卡死。 | `kRiskRejectThrottle` |
| 6 | **內部 STP** | 同帳戶跨策略：新買價 ≥ 在途最低自家賣價，或新賣價 ≤ 在途最高自家買價即攔截。 | `kRiskRejectSelfTrade` |
| 7 | **行情時效** | 商品 `md_state ≠ VALID`（`RECOVERING`/`STALE`）或 `now − last_md_ts > max_md_age_ns` 時禁止開倉。 | `kRiskRejectStaleMd` |

撤單（`CANCEL`）永遠只檢查撤單桶，在 `HALTED`、行情失效時也一律放行。

### 2.3 最壞在途曝險公式

```text
BUY :  confirmed_pos + pending_buy  + hw_reserved_buy  + Δ  ≤  max_long_pos
SELL:  confirmed_pos − pending_sell − hw_reserved_sell − Δ  ≥ −max_short_pos
```

- **非原子改單**（Cancel/Replace 分兩步，`atomic_replace = false`）：舊單仍在 `pending_*` 裡，且可能和新單同時成交，因此 Δ = 新單**全量**。
- **原子改單**（交易所保證替換）：Δ = max(0, new_qty − orig_leaves)。
- 全部加減在 `__int128` 內完成，對極端數值不會溢位。

### 2.4 1,000 萬筆對抗式 Fuzz

`tests/test_risk_and_kill_switch.cpp` 隨機產生 1,000 萬筆委託意圖：正常價、`INT64_MAX/3` 與 `INT64_MIN` 溢位誘餌、漲跌停帶外、超量/負量/零量、STP 交叉、過期行情、名目超限、混合亂數，並每 16,384 筆隨機切換全域閘門、持倉、行情健康度。每筆被風控放行的單都交給**獨立 Oracle** 重算全部不變量。

| 指標 | 結果 |
| :--- | :--- |
| 放行 / 攔截 | 1,362,818 / 8,637,182 |
| **違規穿透** | **0** |
| 迴圈內 `operator new` | 0 |

---

## 三、Tier 2 盤中監控與多層 Kill Switch

### 3.1 監控指標與處置

| 指標 | 觸發 | 建議處置 |
| :--- | :--- | :--- |
| 連續拒單 ≥ 門檻 | `kBreachConsecutiveRejects` | `STRATEGY_KILL` |
| OTR 超限（委託數 > `max_otr_ratio × 成交數`） | `kBreachOtrExceeded` | `STRATEGY_KILL` |
| MtM 虧損超軟限 | `kBreachDailyLoss` | `LEVEL1_REDUCE_ONLY` |
| MtM 虧損超硬限 / 最大回撤 | `kBreachDailyLoss` / `kBreachMaxDrawdown` | `LEVEL2_HARD_FLATTEN` |
| 最老未確認在途單齡 > 門檻 | `kBreachUnackedOrderAge` | `LEVEL3_OOB_DISCONNECT` |

### 3.2 Kill 層級

```mermaid
stateDiagram-v2
    [*] --> LOCKED_STARTUP: 開機 / 重啟（安全鐵律）
    LOCKED_STARTUP --> ACTIVE: try_unlock（授權 token + 5 項安全條件全滿足）
    ACTIVE --> LEVEL1_REDUCE_ONLY: 軟限超標
    LEVEL1_REDUCE_ONLY --> LEVEL2_HARD_FLATTEN: 回撤 / 硬虧損
    ACTIVE --> LEVEL2_HARD_FLATTEN
    LEVEL2_HARD_FLATTEN --> LEVEL3_OOB_DISCONNECT: 心跳逾時（Dead-man）
    ACTIVE --> LEVEL3_OOB_DISCONNECT
    LEVEL3_OOB_DISCONNECT --> LOCKED_STARTUP: 重啟
```

- **L2 Hard Flatten**：新單出口鎖死，透過**保留撤單頻寬**送出 `MassCancel(GLOBAL)`，回報入口保持開啟繼續核帳。
- **L3 OOB Disconnect**：`check_watchdog()` 發現心跳逾時，直接關閉 OOB 出口並觸發交易所 Cancel-on-Disconnect；測試中模擬交易所上 2 筆掛單全數撤除。
- **解鎖條件**（`try_unlock`，任一不滿足即回傳對應 bit）：授權 token 正確、行情連續有效、未知單 = 0、對帳 100% 一致、看門狗健康、無中段損壞。

---

## 四、非阻塞雙軌控制面

### 4.1 離散動作軌：`ControlPlane`

- 控制執行緒 `submit_command()` 推入 SPSC Ring；交易核心每圈 `poll_one()` 一次，**空佇列只有一次 L1 讀取**。
- **`cmd_id` 冪等**：固定容量開放定址快取 `cmd_id → ControlAck`。重送同一 `cmd_id` 回傳原結果（`DUPLICATE_CMD` + 原 status），不重複執行。
- **`expected_version`**：版本不符回 `VERSION_MISMATCH`，避免兩個運維同時調參互蓋。
- **確定性**：每次套用都在事件邊界輸出 `ControlAppliedRecord`（`cmd_id`、`op`、套用時戳、新的 config / RCU 版本、目標與數值、ack 狀態）寫入 Journal，重播時精準還原參數切換時間點。

### 4.2 大型參數表軌：`RcuParamStore<T, 4>`

```text
publisher:  validate(candidate) → 寫入下一個已回收的 slot → active_slot_.store(release)
            → published_epoch_.store(new_epoch) → 舊 slot 標記 retired_epoch = new_epoch
reader:     active_slot_.load(acquire) → 讀 payload → quiescent_state() 宣告 epoch
回收：      slot 只有在 reader_epoch ≥ retired_epoch 後才能被覆寫（QSBR）
```

| 驗證 | 結果 |
| :--- | :--- |
| 10 萬次併發熱調參（TSan） | **0 Torn Reads**、0 版本倒退，驗證失敗的候選參數表（6 次）不會被發布 |
| 冪等 / 版本檢核 / 重播 | 重送 `cmd_id` 不重複執行；Journal 重播還原參數切換點 100% 一致 |

---

## 五、`mmap` 分段 Journal、Snapshot 與耐久模式取捨

### 5.1 檔案格式

```text
seg_000001.lltsj  (預先 ftruncate 至 segment_size，mmap(MAP_SHARED))
┌ SegmentFileHeader (64B) ─ magic "LLTSSEG2" | version | segment_id | SCHEMA_HASH
│                           start_seq | created_ts | capacity | flags | header_crc32c
├ Record ─ [seq 8B][ts 8B][kind 2B][len 2B][crc32c 4B][commit_magic 4B][rsv 4B] + payload (8B 對齊)
├ Record ...
└ (未使用區：全 0)
```

- CRC32C（Castagnoli）：ARMv8 `__builtin_arm_crc32c*` 硬體版，與查表軟體版逐位元組比對 0–512 B 全部一致。
- **`commit_magic` 最後以 `release` 寫入**。復原掃描時：
  - 最後一筆 commit 缺失或 CRC 錯，且之後沒有任何已提交紀錄 → **Uncommitted Tail**，安全略過（`OK_TAIL_TRUNCATED`）。
  - 損壞紀錄**之後還有**合法已提交紀錄 → **Mid-log Corruption**，回報段號與偏移、隔離，`try_unlock` 拒絕解鎖。

### 5.2 `AsyncMmap` vs `StrictWal`

| 模式 | 送單前 | 崩潰時可能遺失 | Apple M3 實測 |
| :--- | :--- | :--- | :--- |
| `AsyncMmap` | 寫入 mmap 緩衝即放行，背景溫執行緒定期 `msync(MS_ASYNC)` | 未刷盤窗口內的紀錄（`unflushed_records()` / `unflushed_bytes()` 可量化） | 平均 **47.6 ns/rec**（21.0 M/s）；sync 前未刷盤 500,000 筆 / 38.15 MB |
| `StrictWal` | 意圖紀錄 `msync(MS_SYNC)` 完成才放行送出 | 0 筆已送出訂單缺少耐久意圖 | **P50 17.5 µs、P99 22.7 µs、P99.9 27.3 µs**（另一輪 APFS 繁忙時 P99 達 1.35 ms、P99.9 11.8 ms） |

::: warning macOS 耐久性注意
macOS 上 `msync(MS_SYNC)`/`fsync` 只保證資料交給磁碟控制器，**不保證斷電後落在快閃記憶體上**；真正的斷電耐久需要 `fcntl(F_FULLFSYNC)`（毫秒級）。本階段的 `kill -9` 崩潰模型（行程死、OS 存活）下，`mmap` 共享頁已在 page cache 中，兩種模式都不會遺失已提交紀錄；差異只在**整機斷電**。
:::

### 5.3 SnapshotManager

一致切點輸出：各通道序號水位（journal / md / exec / drop copy）、委託簿、OMS 在途單、持倉與現金帳本、風控額度、參數與 RCU 版本、Kill 層級，以及成交去重 ID。寫檔順序為 `<path>.tmp` → `fsync` → `rename`，崩潰在寫到一半時只會留下殘缺的 `.tmp`，前一份有效 Snapshot 不受影響（1,000 次崩潰測試中有 166 次專門打這個時間點）。

---

## 六、行情 Gap 補包狀態機

```mermaid
stateDiagram-v2
    [*] --> UNINITIALIZED
    UNINITIALIZED --> BOOK_VALID: 首包 seq = 1
    UNINITIALIZED --> RECOVERING: 首包 seq > 1（中途加入）
    BOOK_VALID --> RECOVERING: MoldUDP64 序號缺口（同步把風控 md_state 設為 RECOVERING）
    RECOVERING --> RECOVERING: 增量包存入有界環形緩存（滿了丟最舊）/ 落後的 Snapshot 被拒
    RECOVERING --> BOOK_VALID: Snapshot(S) 接合成功
    RECOVERING --> STALE: 接合後簿交叉（一致性檢查失敗）/ 外部 mark_stale
    STALE --> BOOK_VALID: 新 Snapshot 接合成功
```

### 接合點陷阱（Snapshot + Incremental Splice）

1. **緩存要從斷號那一刻開始**：Snapshot 請求在路上的期間仍有增量包抵達，丟掉它們就會在 `S+1 … 第一個緩存序號` 之間留下新缺口。
2. **接合覆蓋檢查**：丟掉 `seq ≤ S` 後，剩下的緩存第一筆必須正好是 `S+1`，而且整段連續無洞；否則代表 Snapshot 比緩存還舊（或緩存滿了被擠掉最舊的一段）→ 拒絕這份 Snapshot（`StaleSnapRej`）並再要一份更新的。緩存是有界環形，滿了丟最舊、保留最新視窗，確保更新的 Snapshot 一定接得上。
3. **丟棄 `seq ≤ S`**：這些變更已經包含在 Snapshot 裡，重放會造成重複扣減。
4. **排序 + 去重**：亂序抵達的緩存包先排序、同序號只留一份，再連續套用。
5. **成交統計也要還原**：`last_trade` / `total_volume` 不在委託簿裡，Snapshot 要一起帶（新增 `L3OrderBook::restore_trade_stats()`）。

| 測試（`tests/test_persistence_and_gap_recovery.cpp`） | 結果 |
| :--- | :--- |
| 注入異常（隨機丟包、亂序、超出視窗大斷號） | **240 次** |
| 偵測缺口 / 成功復原 | 189 / 189 |
| 被拒絕的落後 Snapshot | 42 |
| **行情失效期間觸發新單** | **0** |
| 復原後與模擬交易所真實簿逐筆比對 | **100% 一致** |

---

## 七、Warm Restart 與三方對帳

### 7.1 重啟流程

```mermaid
flowchart LR
    A[重啟<br>LOCKED_STARTUP] --> B[載入最後有效 Snapshot]
    B --> C[重播 seq > snapshot.journal_seq<br>對外送單 I/O 封鎖]
    C --> D{Journal 掃描}
    D -- Mid-log Corruption --> X[隔離 / 拒絕解鎖]
    D -- OK / Tail 略過 --> E[三方比對<br>本地 OMS × Venue Open Orders × Drop Copy]
    E --> F[產生修正事件<br>重算持倉與在途額度<br>同步進 Tier 1 風控]
    F --> G{未知單 = 0<br>帳本一致<br>行情有效}
    G -- 是 + 顯式授權 --> H[ACTIVE]
```

### 7.2 差異分類與處置

| 類型 | 判斷 | 處置 |
| :--- | :--- | :--- |
| **孤兒單** | 交易所有、本地無（送出後、落盤前崩潰） | 納管進本地 OMS，依 `OrphanPolicy::AUTO_CANCEL` 產生撤單（只走撤單路徑） |
| **幽靈單** | 本地認為在途、交易所沒有（落盤後、送出前崩潰；或已成交/已撤但回報沒收到） | 以 Drop Copy / 場方終態產生帶來源的 `ReconcileCorrectionRecord`，轉換持倉並釋放殘留預留額度 |
| **成交差異** | Drop Copy 有、本地沒有的 `exec_id` | 以場方權威成交補帳（`exec_id` 去重，重複成交不會被算兩次） |
| **餘量差異** | 雙方都有但 `leaves_qty` 不同 | 以交易所為準重新同步 |

### 7.3 1,000 次暴力崩潰注入

`tests/test_crash_recovery_reconcile.cpp` 以 5 次為一個連續 episode（上一次復原後的帳本是下一次的起點），輪流在 6 個關鍵點注入 `kill -9`：

| # | 崩潰點 | 產生的狀況 |
| :-: | :--- | :--- |
| 0 | 額度預留 + WAL 意圖寫入後、送出前 | 幽靈單 |
| 1 | 送達交易所並掛上簿後、WAL 寫入前 | 孤兒單 |
| 2 | 交易所已收單並成交、本機未收 Ack/Fill（一半有 WAL、一半沒有） | 漏成交 + 孤兒/幽靈 |
| 3 | 撤單競態途中（撤單送出 → 對手部分成交 → 撤單完成） | 成交與終態都只在場方 |
| 4 | 寫紀錄寫到一半 | Uncommitted Tail |
| 5 | Snapshot 切換瞬間（新 Snapshot 只寫了一半的 `.tmp`） | 必須退回前一份 Snapshot + Journal |

| 指標 | 結果 |
| :--- | :--- |
| **重複新單** | **0** |
| **最終持倉誤差 / 現金誤差 / 在途額度誤差** | **0 / 0 / 0**（與模擬交易所真實帳逐次比對） |
| 處理孤兒單 / 關閉幽靈單 / 補漏成交 | 167 / 167 / 175 |
| 略過未提交尾筆 / Snapshot 切換崩潰 | 166 / 166 |
| 每次復原後顯式授權解鎖 | 1,000 / 1,000 成功 |

另有 Day-1 黃金撤單競態（持倉 `+6`、在途 `0`、單一新單）在崩潰重啟 + 三方對帳後依然成立。

---

## 八、Apple M3 Phase 2 實測數據（`benchmarks/bench_phase2.cpp`，Release）

### 8.1 `InlinePreTradeRisk` 7 項全檢 + 額度預留

| 量測方式 | 平均 | P50 | P90 | P99 | P99.9 | 吞吐 |
| :--- | ---: | ---: | ---: | ---: | ---: | ---: |
| 每 32 筆計時取平均（≈1 ns 解析度） | **6.13 ns** | **5 ns** | 6 ns | 6 ns | **7 ns** | **163.2 M/s** |
| 單筆計時（受 41.67 ns 量子限制） | — | 0 ns | 42 ns | 42 ns | 42 ns | — |

`AllocationGuard` = 0。目標 `< 25–50 ns` 達標。

### 8.2 控制面零干擾：0 cmd/s vs 1,000 cmd/s RCU 熱調參洪流

快路徑 = MoldUDP64/ITCH 解碼 → L3 簿更新 → RCU 參數讀取 → 7 項風控 → OUCH 樣板 → 控制面輪詢 + quiescent。7 輪交替執行（每輪 200 萬 tick），取各指標中位數；洪流約 91 次發布/輪（≈ 1,000/s × 每輪 ~0.1 s）。

| 量測方式 | 模式 | 平均 | P50 | P90 | P99 | P99.9 |
| :--- | :--- | ---: | ---: | ---: | ---: | ---: |
| 單筆 tick | 0 cmd/s | 49.57 ns | 42 | 83 | 84 | **84** |
| 單筆 tick | 1,000 cmd/s | 49.71 ns | 42 | 83 | 84 | **84** |
| 16 tick 平均 | 0 cmd/s | — | 49 | 52 | 54 | 57 |
| 16 tick 平均 | 1,000 cmd/s | — | 49 | 52 | 57 | 65 |

- **平均 +0.27%、單筆 P99.9 +0%** → 以每 tick 的 P99.9 為準，劣化 < 5% 達標。
- **16 tick 平均的 P99 +3.5–5.6%、P99.9 +4.5–14%**（絕對值約 +3–8 ns）。這是真實成本：每次發布讓讀端吃一輪跨核快取一致性未命中（RCU 指標/epoch 所在的 cache line、參數 slot、控制指令 Ring）。但只有 ~0.015% 的 tick 受影響，低於 P99.9 的 0.1% 門檻；16 tick 平均把每次受影響的 tick 擴散成整批，相當於把這些事件的權重放大 16 倍，因此在該視角會越過 P99.9。

### 8.3 Journal 寫入延遲

| 模式 | 平均 | P50 | P99 | P99.9 |
| :--- | ---: | ---: | ---: | ---: |
| `AsyncMmap`（64B WAL + HW CRC32C） | **47.6 ns** | 0（< 1 量子） | 42 ns | 4.1 µs（新頁首次觸碰的 page fault） |
| `StrictWal`（每筆 `msync(MS_SYNC)`） | 17.45 µs | **17.5 µs** | 22.7 µs | 27.3 µs |

`StrictWal` 約為 `AsyncMmap` 的 **370 倍**，且尾延遲受 APFS 負載影響很大（另一輪 P99.9 達 11.8 ms）。

### 8.4 Warm Restart 極速復原

| 情境 | 結果 |
| :--- | :--- |
| 1 萬筆未結在途單 Snapshot + 100 萬筆尾端 Journal 事件 + 三方對帳（含 50 筆漏成交、50 筆孤兒單） | **59.5 ms**（目標 < 200 ms ✅），重播 **16.8 M events/s**，未知單 0，對帳 Clean |

---

## 九、實作過程中抓到的三個陷阱

### 陷阱 1：41.67 ns 計時量子把干擾藏起來

Apple M3 的 `cntvct_el0` 雖回報 1 GHz，實際每 ≈41.67 ns 才更新一次。單筆計時下，7 項風控的 P50 是 `0 ns`、P99.9 是 `42 ns`；控制面實驗的基準與洪流 P99.9 都是 `84 ns`，看起來「零干擾」。改成**每 N 筆計時取平均**後，解析度變成約 1 ns，才看出洪流確實讓尾端多了幾 ns。教訓：**尾延遲的比較必須先確認計時器解析度遠小於被比較的差值**；在 macOS 上拿不到 PMU cycle counter，就用批次平均，並清楚說明批次平均會放大罕見事件的權重。

### 陷阱 2：背景刷盤執行緒與分段滾動的資料競爭

`AsyncMmap` 的背景溫執行緒原本直接讀寫入端擁有的 `mapped_` / `write_offset_`，寫入端滾動分段時會 `munmap` 舊段 → 背景執行緒可能 `msync` 一塊已被解除映射的區域。既有測試沒有同時開背景刷盤與分段滾動，所以 TSan 一直是綠的。新增 `MmapSegmentedJournal_BackgroundFlusherRacesSegmentRolls`（20 µs 刷盤間隔 × 60 次滾動）後，舊程式碼立刻跑出 **3 個 TSan data race**。修正：寫入端以 `release` 發布 `bg_offset_`（ARM64 上就是一條 `stlr`），分段 `munmap/mmap` 與背景 `msync` 共用 `seg_mu_`；`append()` 快路徑完全不拿鎖。另外在 CMake 中為 TSan 建置設定 `TSAN_OPTIONS=halt_on_error=1`，之後任何 TSan 回報都會讓 `ctest` 失敗，而不是只印警告。

### 陷阱 3：RCU 讀端每 tick 讀兩條被寫入的 cache line

讀端每 tick 都會 `active_slot_.load()` 與在 `quiescent_state()` 讀 `published_epoch_`，原本兩者各自 `alignas(128)`，每次發布讓讀端吃兩次一致性未命中。因為發布端總是同時寫這兩個欄位，改成**放在同一條 cache line**，每次發布少一次跨核未命中。

---

## 十、驗證總表

| 建置 | 結果 |
| :--- | :--- |
| Debug（ASan + UBSan） | 13/13 通過（Phase 0 × 4、Phase 1 × 4 + Python interop、Phase 2 × 4），0 警告 |
| TSan | 13/13 通過，0 data race（`halt_on_error=1`） |
| Release | 13/13 通過，0 警告 |

👉 回到 [各階段實測報告索引](/roadmap/reports#phase-2) ｜ [Phase 0–6 路線與量測尺規](/roadmap/phases)
