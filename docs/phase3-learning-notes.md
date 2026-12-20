# Phase 3 學習筆記與實戰報告：A/B 仲裁、多程序 SHM 匯流排、Supervisor、多策略隔離、FIX 4.4 + SOR、HA Fencing

> **環境快照**：Apple M3（8 Cores = 4P + 4E, ARM64 / ARMv8.6-A, macOS Darwin 27.0.0）｜OS Page Size = **16,384 B**｜Cache Line = **128 B**｜`cntfrq_el0` 回報 1 GHz，計數器實際更新量子 ≈ **41.67 ns**｜Apple Clang（C++23, `-fno-exceptions -fno-rtti`）｜CMake + Ninja
>
> 線上完整版（唯一事實來源見 [`website/roadmap/phase-3.md`](../website/roadmap/phase-3.md)）：<https://cyctw.github.io/llts/roadmap/phase-3>

Phase 3 把單程序系統拆成 10 個程序，並把每個「一個」變成「多個」：兩條行情線、兩個策略、兩個交易所閘道（OUCH / FIX）、兩個核心節點（HA）。這份筆記記下做法、量到的數字，以及踩到的坑。

---

## 一、新增檔案

| 類別 | 檔案 |
| :--- | :--- |
| 行情 | `include/llts/md/ab_feed_arbiter.hpp` |
| 跨程序傳輸 | `include/llts/ipc/shm_region.hpp`、`shm_ring.hpp` |
| Supervisor | `include/llts/supervisor/node_control.hpp`、`apps/llts_node.cpp` |
| 多策略 | `include/llts/core/multi_strategy_core.hpp` |
| 執行 | `include/llts/exec/fix_codec.hpp`、`fix_session.hpp`、`venue_adapters.hpp`、`smart_order_router.hpp` |
| 模擬交易所 | `include/llts/sim/fix_venue_simulator.hpp` |
| HA | `include/llts/ha/ha_fencing.hpp` |
| Schema | `schema/canonical_events.yaml`（新 RejectReason / ControlCmdType，`SCHEMA_HASH = 0x9EE341A8130E9FAB`） |
| 測試 | `tests/test_ab_arbiter.cpp`、`test_shm_ipc.cpp`、`test_fix_protocol.cpp`、`test_multi_strategy_sor.cpp`、`test_ha_failover.cpp`、`test_supervisor_multiprocess.cpp`，輔助 `proc_util.hpp`、`ha_failover_harness.hpp` |
| 基準 | `benchmarks/bench_phase3.cpp` |

---

## 二、重點設計

### 1. A/B 仲裁：什麼時候才算「真的掉了」

只要另一條線還有機會補上，就不該宣告缺口。宣告條件二選一：(a) 兩條線都已越過缺口，再多等 50 µs 寬限；(b) 等滿 1 ms。實測中單線 1% 丟包完全零缺口；兩線獨立丟包時，宣告遺失的訊息數**恰好等於**兩條線同時掉的訊息數，不多也不少。

### 2. 跨程序 Ring：commit 點只有一個

半寫防護的全部祕密是「只有 `write_idx` 的 release store 算數」。消費者永遠不讀 `write_idx` 之後的東西，所以生產者死在 frame 中間沒關係。真正要做的是**恢復**：supervisor 在 `waitpid` 確認死亡之後，清掉所有空閒槽並遞增 `producer_epoch`。之後仍拿著舊 epoch 的 handle（例如只是暫停的殭屍）在 claim 時就會被擋下。120 輪 `kill -9` 中抓到 76–120 個半寫 frame 躺在未提交區，消費端一個都沒看到。

### 3. 崩潰矩陣：每種程序死掉的代價不同

- 策略死：只批撤**它自己**的單。部位是真的，所以保留；曝險要等撤單確認才釋放。
- core 死：立刻鎖出口，但**不要斷 Session**（重連會觸發交易所端 Cancel-on-Disconnect 與序號重置）。新 core 重播 journal 之後，直接用還活著的 ord-gw 對帳。
- ord-gw 死：FIX 序號存在 SHM 裡，新程序續接同一個 Session，不重置。

### 4. 多策略：STP 要看「帳戶」，不是「策略」

兩個策略在同一個帳戶下對敲，是自成交、也是監管問題。核心在每個（商品, 方向）維護一條帳戶掛單鏈，新單進來時與反向鏈比價。已進入 `PENDING_CANCEL` 的掛單不擋：交易所確認撤單後它就不能成交了。若交易所真的先成交，那筆成交照常入帳，這是撤單 vs 成交競態的標準處理。

### 5. FIX：文字協定的成本與 Session 的細節

FIX 編碼 ~43–47 ns、解碼 ~84–87 ns，OUCH 編碼 1.7 ns、解碼 1.1 ns，差了 25–80 倍。Session 層真正難的不是格式，而是「訊息在哪一步算處理完」：

- 先交付給上層、再推進並持久化 `next_in`。順序反過來，中間被殺就會永久丟訊息。
- ResendRequest 自己也會掉，所以要有重送逾時。
- 5% 的 i.i.d. 遺失會讓「從 N 重送到最新」的策略發散。FIX 跑在 TCP 上，實際的遺失型態是偶發缺口或斷線，不是均勻丟包；測試改用 0.2%，並另外測斷線重連。

### 6. HA：fence 在閘道，不在核心

核心自己判斷「我還是不是主」永遠有時間差：被暫停的舊主醒來時，在下一次檢查前一定會以為自己還是主。所以最後一道防線必須放在**送上線路之前**的閘道：每筆委託帶 epoch，閘道只收不小於目前 epoch 的。新主要等閘道公布「舊 epoch 已封鎖」之後，才去計算舊主到底送出了哪些單，這個答案從那一刻起不會再變。實測 100 次注入（一半 SIGKILL、一半 SIGSTOP）：重複 0、遺失 0，閘道擋下 21,603 筆殭屍委託。

---

## 三、M3 實測數字（Release，3–4 次執行的範圍）

| 項目 | 結果 |
| :--- | :--- |
| A/B 仲裁每收到 1 包 | 20.8–21.9 ns（1% 丟包時 20.8–21.2 ns） |
| SHM SPSC 跨程序單向 64B | P50 42 ns / P99 42–84 ns / P99.9 83–2,959 ns |
| SHM SPSC 跨程序單向 256B | P50 83 ns / P99 84–125 ns / P99.9 125–1,291 ns |
| SHM SPSC 吞吐 | 64B：61–317 M events/s（隨核心配置大幅擺動）；256B：30.2–31.4 M events/s |
| FIX vs OUCH NewOrder | FIX 編碼 42.8–46.8 / 解碼 83.8–87.4 ns；OUCH 1.7 / 1.1 ns |
| HA Failover | ≈ 心跳 timeout（2 ms → P50 2.00 ms；5 ms → P50 5.00 ms），偵測後的工作 < 0.1 ms |
| 10 程序節點開機 Stage 0→5 | 12.9–33.8 ms |
| 節點 T2T（md-gw 收 → ord-gw 送） | 預設 P50 ~44 µs（idle sleep 主導）；`--spin` P50 2.13–2.18 µs（OUCH）/ 2.45 µs（FIX），P99 0.6–1.5 ms |

> 42 ns / 83 ns 是 1 個 / 2 個計數器刻度：兩個程序各讀一次同一個 41.67 ns 量子的計數器再相減。`--spin` 的毫秒級 P99 來自 7 個忙等程序跑在 8 核（其中 4 顆 E-core）上，macOS 無法綁核。這是此平台的限制，不是管線本身的成本。

---

## 四、踩到的坑（全部是測試抓到的）

1. **線上對帳的時間切點。** 對帳請求送出之後才 dispatch 的單，閘道快照裡本來就不會有，卻被當成幽靈單結案，之後成交就被忽略，帳本少了部位。教訓：對帳一定要在「請求送出那一刻」定義比較集合。
2. **持久化順序。** FIX 的 `next_in` 若先持久化再交付，中間崩潰就會掉成交。
3. **重送請求會遺失。** 沒有逾時重請求，Session 會永遠卡在 resend pending。
4. **「誰是主」的觀測也需要原子性。** epoch 與 pid 分兩次寫，會被較早 epoch 的慢速失敗者覆寫。改為單一 64-bit 字，並以 CAS 只往前推。
5. **ARM 與 Stage 標記的順序。** 必須先進入 Stage 5（LOCKED），ARM 是最後一步，否則外部會看到「Stage 4 + ARMED」。
6. **測試本身的盲點。** frame 大小循環整除 Ring 容量，所以「跨尾端」從沒發生；基準測試解碼同一個 buffer，被編譯器提到迴圈外。都是看到「不合理的好數字」才回頭查出來的。

---

## 五、尚未完成 / 限制

- 路線圖中「50 萬筆/s 開迴路 10 分鐘」、「1,000 次急停鎖出口 P99 ≤ 1 ms」、「殺策略時他策略 P99 劣化 ≤ 20%」三項尚未量化（功能面已驗證）。
- 行情 A/B 與交易所連線都用 SHM 位元組管道模擬，不是真正的 multicast / TCP。
- HA 只在單機兩個程序之間驗證，沒有網路分割情境。
- macOS 無法綁核，忙等模式的尾延遲受排程支配。
