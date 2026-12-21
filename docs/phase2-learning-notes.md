# Phase 2 學習筆記與實戰報告：同步風控、多層 Kill Switch、RCU 控制面、`mmap` 持久化與崩潰三方對帳

> **環境快照**：Apple M3（8 Cores, ARM64 / ARMv8.6-A, macOS Darwin 27.0.0）｜OS Page Size = **16,384 B**｜Cache Line = **128 B**｜`cntfrq_el0` 回報 1 GHz，計數器實際更新量子 ≈ **41.67 ns**｜Apple Clang（C++23, `-fno-exceptions -fno-rtti`）｜CMake + Ninja
>
> 線上完整版（含圖表，唯一事實來源見 [`website/roadmap/phase-2.md`](../website/roadmap/phase-2.md)）：<https://cyctw.github.io/llts/roadmap/phase-2>

Phase 2 把 Phase 1 的最小交易閉環補上「出事時不會害死自己」的那一層：送單前同步風控、盤中監控與分級 Kill Switch、不干擾快路徑的控制面、可崩潰復原的持久化、行情斷線補包，以及重啟後與交易所三方對帳。

---

## 一、新增檔案

| 類別 | 檔案 |
| :--- | :--- |
| 風控 | `include/llts/risk/inline_pretrade_risk.hpp`、`intraday_monitor.hpp`、`kill_switch.hpp` |
| 控制面 | `include/llts/control/control_plane.hpp`、`rcu_param_store.hpp` |
| 持久化 | `include/llts/persistence/mmap_segmented_journal.hpp`、`snapshot_manager.hpp`、`reconciler.hpp` |
| 行情 | `include/llts/md/gap_recovery_manager.hpp`（+ `L3OrderBook::restore_trade_stats()`） |
| 模擬交易所 | `include/llts/sim/exchange_simulator.hpp`：L3 Snapshot 查詢、Open Orders 查詢、Drop Copy、Cancel-on-Disconnect |
| 測試 | `tests/test_risk_and_kill_switch.cpp`、`test_control_plane_rcu.cpp`、`test_persistence_and_gap_recovery.cpp`、`test_crash_recovery_reconcile.cpp` |
| 基準 | `benchmarks/bench_phase2.cpp` |

---

## 二、重點設計

### 2.1 Tier 1 同步風控（7 項）
1. 四級閘門（全域/帳戶/策略/商品，`ACTIVE`/`REDUCE_ONLY`/`HALTED`）。`REDUCE_ONLY` 只放行撤單與「即使所有同向在途單全部成交也不穿零」的減倉單。
2. Price Collar（bps + ticks）與漲跌停帶。
3. 單筆數量與 `__int128` 名目金額。
4. 最壞在途曝險：`pos + pending_buy + hw_reserved_buy + Δ ≤ max_long`、`pos − pending_sell − hw_reserved_sell − Δ ≥ −max_short`；非原子改單時 Δ = 新單全量（新舊單可能同時成交）。
5. 整數 Token Bucket；撤單用獨立的保留桶。
6. 同帳戶跨策略 STP。
7. 行情 `RECOVERING`/`STALE` 或過期時禁止開倉。

每個商品一個 `alignas(128)` slot：第一條 cache line 放熱可變狀態，第二條放限額。1,000 萬筆對抗 Fuzz + 獨立 Oracle：**0 違規穿透、0 配置**。

### 2.2 Kill Switch 與安全鐵律
- `LOCKED_STARTUP`（開機預設）→ `ACTIVE` → `L1 Reduce-Only` → `L2 Hard Flatten`（鎖新單、保留頻寬 MassCancel、繼續收回報核帳）→ `L3 OOB Disconnect`（心跳逾時鎖門 + 交易所端 COD）。
- 解鎖必須同時滿足：授權 token、行情有效、未知單 = 0、對帳一致、看門狗健康、無中段損壞。缺任何一項都會回傳對應 reject bit。

### 2.3 控制面
- 離散指令：SPSC Ring、`cmd_id` 冪等（重送回傳原結果）、`expected_version` 樂觀檢核、事件邊界輸出 `ControlAppliedRecord` 進 Journal。
- 大型參數表：`RcuParamStore<T, 4>`，QSBR 回收；TSan 下 10 萬次併發熱調參 0 Torn Reads。

### 2.4 持久化
- 分段 `mmap` Journal：64B Segment Header（magic、`SCHEMA_HASH`、segment_id、start_seq、CRC32C），32B Record Header（seq、ts、kind、len、CRC32C、最後才 `release` 寫入的 `commit_magic`）。
- 掃描時區分 **Uncommitted Tail**（安全略過）與 **Mid-log Corruption**（回報段號/偏移、拒絕解鎖）。
- `AsyncMmap`（寫入即放行、背景刷盤、可量化未刷盤窗口）vs `StrictWal`（`msync(MS_SYNC)` 後才放行）。
- Snapshot：`tmp → fsync → rename` 原子替換。

### 2.5 行情 Gap Recovery
斷號 → 同步把風控設為 `RECOVERING` → 有界環形緩存增量包 → 取得 Snapshot `S` → 丟 `seq ≤ S` → 檢查緩存從 `S+1` 起連續 → 套用 → 簿未交叉才回 `BOOK_VALID`。240 次丟包/亂序/大斷號注入：失效期間新單 **0**、復原後與交易所真實簿 **100% 一致**。

### 2.6 Warm Restart 三方對帳
`LOCKED_STARTUP` → Snapshot + Journal 重播（封鎖對外送單）→ 本地 OMS × Venue Open Orders × Drop Copy：孤兒單納管並撤單、幽靈單依場方終態/Drop Copy 補帶來源的修正事件並釋放預留額度、漏成交以權威成交補帳（`exec_id` 去重）、餘量以場方為準。

1,000 次 `kill -9` 注入，6 個崩潰點（預留後送出前、送出後落盤前、已成交未收 Ack、撤單競態、寫一半的尾筆、Snapshot 切換瞬間）：**0 重複新單、0 持倉/現金/在途額度誤差**。

---

## 三、Apple M3 實測（Release, `bench_phase2`）

| 項目 | 結果 |
| :--- | :--- |
| 7 項風控 + 預留 | 平均 **6.13 ns**、**163.2 M/s**；32 筆批次平均 P50 5 ns / P99 6 ns / P99.9 7 ns；0 配置 |
| Tick-to-Trade 0 vs 1,000 cmd/s（7 輪中位數） | 平均 49.57 → 49.71 ns（+0.27%）；單筆 P99.9 84 → 84 ns（+0%）；16 tick 批次 P99 54 → 57 ns、P99.9 57 → 65 ns |
| `AsyncMmap` | 平均 47.6 ns/rec；P99.9 4.1 µs（新頁 page fault） |
| `StrictWal`（`msync MS_SYNC`） | P50 17.5 µs、P99 22.7 µs、P99.9 27.3 µs（APFS 繁忙時 P99.9 可達 11.8 ms） |
| Warm Restart（1 萬在途單 + 100 萬 Journal 事件 + 三方對帳） | **59.5 ms**（< 200 ms），16.8 M events/s |

---

## 四、學到的事

1. **先確認計時器解析度，再比較尾延遲。** M3 計數器每 41.67 ns 才跳一次，單筆量測下「0 cmd/s vs 1,000 cmd/s 的 P99.9 都是 84 ns」完全沒有資訊量。改用批次平均（約 1 ns 解析度）後才看到每次 RCU 發布會讓讀端多付一輪跨核快取未命中。但批次平均會把罕見事件的權重放大 N 倍：每 tick P99.9 沒有變（受影響的 tick 只有 ~0.015%），16 tick 批次的 P99.9 則多了 4.5–14%。兩個數字都要報，並說明各自代表什麼。
2. **TSan 只抓得到測試有跑到的交錯。** 背景刷盤執行緒直接讀寫入端的 `mapped_`/`write_offset_`，分段滾動時還會 `munmap`。既有測試沒有同時開背景刷盤與分段滾動，所以一直是綠的；補上專門的競爭測試後，舊程式碼跑出 3 個 data race。修正為寫入端 `release` 發布 flush 水位 + 分段切換與背景 `msync` 共用 mutex（快路徑不拿鎖）。另在 TSan 建置設 `TSAN_OPTIONS=halt_on_error=1`，避免警告只印出來卻讓測試通過。
3. **一起寫的欄位放同一條 cache line。** RCU 的 `active_slot_` 與 `published_epoch_` 原本各自 `alignas(128)`，讀端每 tick 讀兩者、發布端每次寫兩者 → 每次發布兩次一致性未命中。合併到同一條 cache line 後只剩一次。
4. **`msync(MS_SYNC)` 在 macOS 不等於斷電耐久。** 要防整機斷電需 `F_FULLFSYNC`。在「行程被 `kill -9`、OS 還活著」的模型下，`MAP_SHARED` 頁已在 page cache，Async 與 Strict 都不會遺失已提交紀錄；`StrictWal` 的價值在於整機掛掉時保證「已送出的單一定有耐久意圖」。
5. **Snapshot 切換是一個獨立的崩潰點。** 用 `tmp → fsync → rename` 讓崩潰只留下殘缺的 `.tmp`，復原端自然退回前一份 Snapshot + Journal；崩潰測試專門打這個點 166 次。

---

## 五、驗證

| 建置 | 結果 |
| :--- | :--- |
| Debug（ASan + UBSan） | 13/13 通過，0 警告 |
| TSan（`halt_on_error=1`） | 13/13 通過，0 data race |
| Release | 13/13 通過，0 警告 |
