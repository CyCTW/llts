# Phase 4 實作規格與 Apple M3 實測學習筆記

<div class="llts-badge-row">
  <span class="llts-badge">狀態：已完成 ✅（macOS 範圍）</span>
  <span class="llts-badge">Apple M3 · ARM64 / ARMv8.6-A</span>
  <span class="llts-badge">開迴路 50.9 萬筆/s × 10 分鐘 · 0 未解釋遺失</span>
  <span class="llts-badge">1,000 次急停 P99 64.5 µs</span>
  <span class="llts-badge">dry_run 首筆 P99 11.1 → 2.0 µs</span>
</div>

> **實測環境快照**：Apple M3（8 Cores = 4P + 4E, ARM64 / ARMv8.6-A, macOS Darwin 27.0.0）｜OS Page Size = **16,384 B**｜Cache Line = **128 B**｜`cntfrq_el0` 回報 **1 GHz**，但計數器實際每 **≈41.67 ns** 才跳一次｜Apple Clang（C++23, `-fno-exceptions -fno-rtti`）｜CMake + Ninja｜Release `-O3 -mcpu=native`

Phase 4 原本的主題是「OS 調優與 Kernel Bypass」。其中 `isolcpus`、`nohz_full`、綁核、HugePages、`AF_XDP`、DPDK、`ef_vi` 都需要 Linux 實體機與對應網卡，macOS 做不到。因此這一階段在 M3 上做的是 macOS 能誠實完成的部分：

1. **開迴路壓測器**：以排程時間計延遲，修正 Coordinated Omission。
2. **補量 Phase 3 留下的 3 個「待量測」項目**：50 萬筆/s × 10 分鐘、1,000 次急停 P99、殺策略時他策略的 P99 劣化。
3. **Sparse Burst 冷快取壓測與 `dry_run` Cache Warming**。
4. **熱路徑微調的單變量 A/B**：大部分沒有幫助，全部如實記錄並回退。
5. **Kernel-bypass 傳輸抽象**：零拷貝契約，3 個真實後端加 3 個 NIC 語意 mock，並附上 ef_vi / DPDK / AF_XDP 對照表。

Linux 實機的 `Lwire` 量測（`AF_XDP` vs Socket 降 60%+、`ef_vi` < 2 µs）**沒有做**，原因見第九節。

---

## 一、Phase 4 新增 / 修改模組

| 模組 | 檔案 | 職責 |
| :--- | :--- | :--- |
| **開迴路壓測器** | `include/llts/loadgen/open_loop.hpp` | `OpenLoopSchedule`：固定速率（`start + i·1e9/rate`，128-bit 整數不漂移）、Poisson（指數間隔，SplitMix64 決定性）、Sparse Burst（每 `burst_gap` 一次 `burst_size` 筆）。`run_open_loop` 以**排程時間**為起點計延遲，另記服務時間；`record_with_expected_interval` 補回 closed-loop 漏掉的樣本；`print_hdr_distribution` 輸出 HdrHistogram 格式。 |
| **錄製工作負載** | `include/llts/loadgen/recorded_workload.hpp` | `record_closed_loop(steps, seed)` 把模擬交易所的 MD datagram 與 exec 回報錄成 frame 序列；`replay_digest` 重播並算 SHA-256；`build_warmup_datagram` 產生 `dry_run` 用的暖機封包。 |
| **`dry_run` 暖機** | `include/llts/core/trading_pipeline.hpp` | `TradingPipeline::dry_run(buf, len)`：解碼 → 唯讀查簿 → 在策略**複本**上跑 → `const` 風控 `evaluate_new` → OUCH 樣板寫入私有 sink。不改任何狀態、不送出任何東西。 |
| **微調開關** | `trading_pipeline.hpp`、`order_state_machine.hpp`、`itch_codec.hpp`、`moldudp64_codec.hpp`、`l3_order_book.hpp` | `HotPathTuning<BatchPrefetch, BranchlessRisk, OmsKeySoA, DecodeHints>` 範本開關；`DefaultTuning = BaselineTuning`（沒有任何開關通過晉級門檻）。 |
| **零拷貝傳輸** | `include/llts/net/zero_copy_transport.hpp` | `ZeroCopyTransport` concept + 契約 C1–C6；`InMemoryZcTransport`、`ShmZcTransport`、`PosixZcTransport`、`MockEfViTransport`、`MockDpdkTransport`、`MockAfXdpTransport`；`ZcEgressAdapter`、`drive_zero_copy` 把任一後端接上管線。 |
| **偽共享實驗** | `include/llts/perf/false_sharing.hpp` | SPSC 計數器游標 `PACKED` / `PAD_64` / `PAD_128` 三種排列。 |
| **節點演練** | `apps/llts_node.cpp`、`include/llts/supervisor/node_control.hpp` | `--md-rate`（模擬交易所改為開迴路排程）、`--quote-interval-us`、`--kill-drill N`、`--strategy-kill-drill K`；drained 對帳；`GwOrderView` 終態單 2 秒後刪除（Phase 3 的「只插入不刪除」限制已解除）。 |
| **A/B 仲裁統計** | `include/llts/md/ab_feed_arbiter.hpp` | 新增 `snapshot_skipped_msgs`：Snapshot 重同步跳過的訊息也要計入，對帳才能閉合。 |
| **測試** | `tests/test_phase4_*.cpp`（5 個） | 開迴路排程與 CO 修正、`dry_run` 不送單、傳輸契約一致性、微調 SHA-256 等價、節點演練。 |
| **基準** | `benchmarks/bench_phase4.cpp` | 5 個章節，本頁所有數字皆出自此程式與 `llts_node`。 |

---

## 二、開迴路壓測器與 Coordinated Omission

Closed-loop 壓測器「等上一筆做完才送下一筆」。系統卡住時它也跟著停，卡住期間本該送出的請求從未存在，延遲分布因此看起來很漂亮。這就是 Coordinated Omission（CO）。

開迴路壓測器事先排好每一筆的**排程時間**，延遲 = 完成時間 − 排程時間。若產生器自己落後（`started late`），落後的時間也算進延遲，因為真實市場不會等你。

**測試證明（`test_phase4_open_loop`）**：模擬服務每 50 筆卡 1 ms，其餘 10 µs；以 100 µs 間隔排程 5,000 筆。

| 觀點 | > 500 µs 的樣本數 |
| :--- | :--- |
| Closed-loop（只量服務時間） | **1** |
| 開迴路（排程時間起算） | **56** |
| Closed-loop + `recordValueWithExpectedInterval` 補樣本 | **≈50** |

最大起跑落後恰為 990 µs、晚起跑 110 次，與理論值一致。

### M3 實測：單核管線的開迴路掃描（183,989 個錄製 frame）

| 負載 | 開迴路 P50 / P99 / P99.9 / max (ns) | 服務時間 P50 / P99 / P99.9 (ns) | 晚起跑 > 1 µs |
| :--- | :--- | :--- | :--- |
| 固定 1 M/s | 44 / 539 / 1,143 / 19,427 | 41 / 501 / 919 | 0.0% |
| 固定 4 M/s | 49 / 531 / 619 / 6,953 | 0 / 501 / 543 | 0.1% |
| 固定 8 M/s | 74 / 1,003 / 1,343 / 2,770 | 0 / 501 / 543 | 0.4% |
| 固定 10 M/s | 397 / 5,535 / 7,743 / 8,996 | 41 / 501 / 543 | 31.4% |
| 固定 12 M/s | **5,183 / 42,751 / 49,407** / 51,124 | 41 / 501 / 543 | 76.3% |
| Poisson 4 M/s | 62 / 807 / 1,231 / 6,138 | 41 / 501 / 543 | 0.1% |
| Poisson 8 M/s | 190 / 2,991 / 4,383 / 5,467 | 41 / 501 / 543 | 12.9% |
| 固定 1 M/s + 每 20 ms 卡 500 µs | 46 / **317,439 / 483,327** / 500,111 | 41 / **501 / 791** | 2.8% |

- **飽和點約 13.9 M frame/s**（服務時間平均 ≈72 ns/frame）。超過 10 M/s 後佇列累積，開迴路 P99 從 1 µs 暴增到 43 µs，服務時間卻完全不變。只看服務時間的話，會以為 12 M/s 毫無壓力。
- **最後一列是 CO 的教科書案例**：同一次執行，closed-loop 報 P99 501 ns，開迴路報 P99 317 µs，相差 630 倍。
- 服務時間 P50 出現 `0`，是因為 M3 計數器每 41.67 ns 才跳一次，單一 frame 常在同一個 tick 內做完。所以本頁的單筆延遲都只有 ±42 ns 的解析度；平均值則用批次計時另外量。

---

## 三、補量 Phase 3 的待量測項目（10 程序 `llts_node`）

### 3.1 開迴路 50 萬筆/s 連跑 10 分鐘

```bash
./build-release/llts_node supervisor --md-rate 420000 --quote-interval-us 2000 --duration-ms 600000
```

exchange-sim 改用 `OpenLoopSchedule` 產生行情：每步的 ITCH timestamp 就是**排程時間**，落後時一次最多補 256 步。A/B 兩線各自隨機丟 1% 封包，ring 滿時照 UDP 語意直接丟（`pipe-full`）。md-gw 以「排程時間 → 寫入委託簿」計延遲。原本停排程後等待 300 ms，客戶單仍可能產生行情。現在模擬器同時凍結排程與客戶單輸入，發布最終筆數，並持續送出 MoldUDP64 心跳。若末包雙線都遺失，仲裁器依心跳序號宣告缺口並前移一次。監督程序等待以下等式成立，超時或超額即失敗。下表保留 Phase 4 當時的 10 分鐘效能量測。

```text
generated = forwarded + gap-declared + snapshot-skipped   （差值 = unexplained）
```

| 項目 | 結果（600.3 秒） |
| :--- | :--- |
| 產生訊息 / 封包 | **305,433,002 筆（508.8 k msg/s）** / 272,374,306 包（453.7 k pkt/s） |
| 轉發進委託簿 | 304,851,592 |
| 宣告缺口 / Snapshot 跳過 | 35,624 / 545,786（27,951 次 Snapshot） |
| A 線丟 / B 線丟 / 兩線同時丟 | 2,725,850 / 2,723,728 / 27,121 包（51,913 筆訊息） |
| ring 滿丟包（UDP 語意） | 38,168 次（單線，由另一線補回或宣告缺口） |
| **未解釋遺失** | **0**（drained） |
| 開迴路延遲（排程 → 委託簿） | P50 **1.0 µs** / P99 **29.6 µs** / P99.9 **479 µs** / P99.99 25.3 ms / max 61.9 ms |
| 產生器最大落後 | 54.5 ms（796,786 步晚於排程） |
| 崩潰 / 卡死 / 重複委託 | 0 / 0 / 0 |
| 同時段 T2T（md-gw → ord-gw OUCH） | P50 34.3 µs / P99 79.4 µs / P99.9 279 µs（預設模式，非忙等） |

> 誠實解讀：
> - **50 萬筆/s × 10 分鐘、0 未解釋遺失：達成 ✅。** 對帳逐筆閉合：304,851,592 + 35,624 + 545,786 = 305,433,002。
> - **尾延遲不好看。** P99.99 25 ms、max 62 ms，產生器自己也曾落後 54.5 ms。exchange-sim 與 md-gw 兩個忙等程序，加上其他 8 個程序，擠在 4P+4E 的 M3 上，macOS 會把忙等程序搬到 E-core 或搶佔它們，而且無法綁核。開迴路量法把這些全部算進去，沒有藏起來。
> - 要讓 P99.99 進入微秒級，需要 Linux `isolcpus` + 綁核 + `nohz_full`，這留在 Linux 實機上做。

### 3.2 1,000 次急停（Kill Switch）

`--kill-drill 1000` 交替兩種急停方式：

- **ctrl 路徑**（偶數次）：supervisor 送 `DISARM_TRADING` → core 處理 → 寫 SHM `trading_state = LOCKED`。
- **帶外閘門**（奇數次）：supervisor 直接寫 SHM `trading_state`，不經過 core。

延遲 = 發出急停 → 兩個 ord-gw 迴圈**都**第一次看到 `LOCKED` 的時間（取較晚者）。ord-gw 每送一筆單前都會讀閘門，看到 `LOCKED` 之後就不會再有新單出口。首次急停與每次重新 ARM 後都要先等兩個閘門看到 ARMED，避免閘門跳過狀態轉換。

| 模式 | ctrl 路徑 P50 / P99 / P99.9 | 帶外閘門 P50 / P99 / P99.9 | 全部 1,000 次 P50 / **P99** / max | 逾時 |
| :--- | :--- | :--- | :--- | :--- |
| 預設（idle sleep 20 µs） | 32.3 / 64.8 / 121 µs | 22.7 / 42.8 / 524 µs | 28.5 / **64.5 µs** / 524 µs | 0 |
| `--spin`（7 程序忙等） | 1.0 µs / 4.33 ms / 25.0 ms | 0.7 µs / 465 µs / 5.47 ms | 0.9 µs / **1.53 ms** / 25.0 ms | 0 |

> 誠實解讀：
> - **預設模式 P99 = 64.5 µs，遠低於 1 ms 門檻 ✅。** 延遲主要是 ord-gw idle 時的 20 µs sleep，ctrl 路徑還要再多睡一次（core）。
> - **`--spin` 模式 P50 不到 1 µs（只需一次快取同步），但 P99 = 1.53 ms，不及格 ❌。** 7 個忙等程序 + supervisor 超過 4 個 P-core，被搶佔的 ord-gw 要等下一個排程時槽才看得到閘門。這正是 Phase 3 觀察到的同一個 macOS 排程問題。
> - 1,000 次全部成功，0 逾時；過程中重複委託 0。

### 3.3 殺死 1 策略時他策略的 P99 劣化

`--strategy-kill-drill 10`：先量 2 秒基準，接著 10 次「`kill -9` strategy0 → supervisor 重啟 → 重新 ARM → 再觀察 300 ms」，最後再量 1 秒基準。ord-gw 依 `fault_window` 旗標，把 strategy1 的 T2T 分成「正常」與「故障窗內」兩個直方圖。

| 模式 | 場 | 正常 P50 / P99 | 故障窗 P50 / P99 | **P99 變化** |
| :--- | :--- | :--- | :--- | :--- |
| 預設 | venue 0（OUCH） | 41.7 / 85.0 µs | 43.0 / 85.5 µs | **+0.6%** ✅ |
| 預設 | venue 1（FIX） | 41.7 / 85.5 µs | 41.5 / 84.5 µs | **−1.2%** ✅ |
| `--spin` | venue 0 | 2.13 µs / 819 µs | 2.18 µs / 1.51 ms | **+84.0%** ❌ |
| `--spin` | venue 1 | 2.46 µs / 338 µs | 2.46 µs / 506 µs | **+49.7%** ❌ |

> 誠實解讀：
> - 預設模式下他策略 P99 劣化在 ±1% 內，符合 ≤ 20% 門檻；故障窗共 3.2 秒，涵蓋 10 次重啟。
> - `--spin` 模式的 P50 完全不變（2.1–2.5 µs），代表管線本身沒被拖慢。P99 則從 0.3–0.8 ms 漲到 0.5–1.5 ms：被殺的 strategy0 在重啟時會 fork / exec / 暖機，搶走本來就不夠的 CPU。在無法綁核的 macOS 上這是排程問題，不是隔離設計的問題。Linux 上把每個工作程序綁在獨立 isolated core 後應重新量。

---

## 四、Sparse Burst 冷快取與 `dry_run` Cache Warming

**情境**：100 次突發，每次 20 frame，突發之間靜默 50 ms。靜默期間 L1/L2、TLB、分支預測器會被別的東西（或 OS）洗掉，每次突發的**第一筆**最慢。

**`dry_run(buf, len)`** 在靜默期每 20 µs 空跑一次完整熱路徑：

1. 解碼暖機封包（Add / Executed / Cancel / Delete）。
2. 對委託簿做**唯讀**查詢與 prefetch。
3. 在策略的**複本**上跑一次。
4. 呼叫 `const` 的 `evaluate_new` 做風控。
5. 把 OUCH 樣板 `patch_to` 寫進私有 sink。

不改委託簿、OMS、風控額度、序號，也不呼叫 transport。測試以快照比對證明 frame 數、bytes、SHA-256 都不變。

| 靜默時行為（3 輪） | 首筆 P50 / P90 / P99 / max (ns) | 第 2–20 筆 P50 / P99 | 全部 P99.9 / P50 | `dry_run` 次數 |
| :--- | :--- | :--- | :--- | :--- |
| sleep（不暖機） | 2,815 / 6,527 / **11,135** / 68,285 | 501 / 5,983 | 40.1× | 0 |
| **sleep 20 µs + `dry_run`** | **501** / 1,215 / **2,007** / 3,000 | 125 / 1,047 | **17.4×** | 927,620 |
| spin（不暖機） | 291 / 1,003 / 3,007 / 3,416 | 125 / 835 | 18.7× | 0 |
| **spin + `dry_run`/20 µs** | **208** / 627 / **1,583** / 2,500 | 125 / 751 | **11.8×** | 1,493,310 |
| spin + 汙染 1 MiB/20 µs（不暖機） | 1,127 / 2,175 / 3,071 / 3,833 | 166 / 1,375 | 18.5× | 0 |
| **spin + 汙染 + `dry_run`** | **667** / 1,503 / **2,335** / 2,417 | 166 / 1,295 | **13.6×** | 820,684 |
| 參考：持續熱（無間隔） | P50 42 / P99 501 / P99.9 543 | — | 12.9× | — |

- `dry_run` 單次成本 **33.2 ns**（批次 20 萬次計時）。
- 原量測使用的 100,000 步閉環雜湊前綴為 `8e1e68694624f0da`。加入 OMS 改單互斥後，同種子錄製共 163,476 個 frame，送出 27,273 筆委託，重播前綴為 `2c7f6ac00af4527b`。上方延遲數字保留原量測條件。

> 誠實解讀：
> - **`dry_run` 有效**：sleep 情境首筆 P50 降 5.6×（2,815 → 501 ns），P99 降 5.5×（11.1 → 2.0 µs）；有快取汙染時首筆 P50 降 41%。
> - **「P99.9 / P50 < 2.5–3×」沒有達成 ❌**，而且在 M3 上這個指標本身就量不準：
>   - P50 只有 1–3 個 tick（42–125 ns），分母的量化誤差就有 ±33–100%。
>   - 工作負載混合了 MD frame 與 exec frame，兩者天生成本不同。即使完全沒有冷快取的「持續熱」參考，比值也是 12.9×。
>   - 加上 `dry_run` 後的 11.8×，已經和持續熱一樣好。
>   - 這個門檻應改成「首筆 P99 / 持續熱 P99」，或在 Linux 上用 ns 解析度的 TSC 重量。

---

## 五、熱路徑微調：單變量 A/B（大多沒用，如實回退）

**方法**：

- 每個開關單獨打開（B），其他全關（A）。
- 每組 9 輪、A/B 順序逐輪交替，取 median、[min..max] 與 bootstrap 95% CI。
- 原效能量測每輪跑完整的 183,989 frame。改單互斥後的事件差異見 [Phase 6](/roadmap/phase-6)。
- **晉級門檻（Astra gate）**：最差輪 P99.9 降 ≥ 20%，**或**吞吐增 ≥ 30%。
- 每個開關都必須保持 SHA-256 位元一致：`test_phase4_microopt_equivalence` 驗證全部 16 種組合 × 2 個 seed 都等於更新後的 golden digest，並做 30 萬次隨機 OMS 操作的 4 變體差分。

| 開關 | 想法 | A ns/frame（CI95） | B ns/frame（CI95） | 吞吐 | 最差 P99.9 | 位元一致 | 判定 |
| :--- | :--- | :--- | :--- | :--- | :--- | :--- | :--- |
| `BatchPrefetch` | 先掃一遍 datagram，對每筆 A/E/X/D/U 的 order ref prefetch hash 槽，再解碼 | 71.96（71.81–72.17） | 75.14（74.86–75.33） | **−4.2%** | 543 → 543 | ✅ | ❌ 回退 |
| `BranchlessRisk` | 7 項風控算成 bit mask，`countr_zero` 查表得第一個拒絕原因 | 72.46（71.96–72.63） | 72.18（71.82–72.52） | +0.4% | 543 → 543 | ✅ | ❌ 回退 |
| `OmsKeySoA` | OMS 開放定址表的 key 抽成獨立陣列，探測只碰 8 B/槽 | 72.63（72.18–73.27） | 72.05（71.82–73.02） | +0.8% | 587 → 583 | ✅ | ❌ 回退 |
| `DecodeHints` | ITCH / MoldUDP64 驗證分支加 `[[likely]]` / `[[unlikely]]` | 72.26（71.99–72.87） | 72.79（72.36–72.94） | −0.7% | 587 → 587 | ✅ | ❌ 回退 |
| 四個全開 | — | 72.15（71.57–72.37） | 74.87（74.74–75.08） | −3.6% | 543 → 543 | ✅ | ❌ 回退 |

**為什麼都沒用？**

- **工作集太小。** 錄製工作負載的委託簿與 OMS 全部留在 M3 的 L2（P-core 16 MB），prefetch 預取的資料本來就在快取裡，多一次掃描只增加成本，所以 `BatchPrefetch` 變慢 4%。
- **分支本來就可預測。** 風控幾乎都通過，`BranchlessRisk` 把「通常不做的檢查」都做了，抵銷了省下的分支。
- **`OmsKeySoA` 的 CI 與 A 重疊**：OMS 在途單只有數百筆，探測鏈很短。
- **`DecodeHints`**：Apple Clang 對這些分支原本就排出了正確的 fall-through。
- **單筆 P99/P99.9 全部卡在 501 / 543 ns**：這是計數器 tick 的整數倍（12–13 tick），一般微調改變的量小於一個 tick，用 P99.9 判定本來就幾乎不可能過。

因此 `DefaultTuning = BaselineTuning`：開關的程式碼留著（測試涵蓋、方便在 Linux / x86 重測），但生產預設不開。

### 偽共享：SPSC 游標排列（2 執行緒、2,000 萬筆）

| 排列 | M items/s（median [min..max]） |
| :--- | :--- |
| `PACKED`（head/tail 同一快取行） | **95.7** [76.0..116.5] |
| `PAD_64` | 37.7 [37.1..38.9] |
| `PAD_128` | 38.1 [37.4..39.2] |

> 誠實解讀：**結果與教科書相反，而且變異很大**（packed 介於 76–117）。最可能的解釋：
> - macOS 不能綁核，兩個執行緒常被排到同一個 P-core cluster，甚至輪流跑在同一核上。此時「同一行」代表共用 L1/L2，反而更快。
> - packed 的寬範圍也顯示它對排程位置非常敏感。
>
> 我們**沒有**把 Phase 0 的 128 B padding 拿掉。它在 Phase 0 的跨核 ping-pong 實驗中有效（`P50` 降 2.02×）。這一題要在 Linux 上綁兩個不同實體核重測。

---

## 六、Kernel-Bypass 零拷貝傳輸抽象

### 6.1 契約（`include/llts/net/zero_copy_transport.hpp`）

介面的形狀刻意照著 bypass API（描述子 ring + 預先註冊的 buffer）設計。Socket 後端反而是特例。

| 編號 | 契約 | 說明 |
| :--- | :--- | :--- |
| **C1** | RX 借出 / 歸還 | `rx_burst(ch, out, max)` 借出最多 `max` 個封包。`RxPacket::data` 指向 transport 擁有的 buffer，在 `rx_release` 之前不得被改寫或回收。歸還順序可任意。歸還未知或已歸還的 buffer 會被忽略並計入 `contract_violations`。 |
| **C2** | 不覆寫，改丟包 | buffer 全部借出時，新到的封包直接丟棄並計入 `rx_dropped_no_buffer`，與 NIC fill ring / mempool 用完時的行為相同。 |
| **C3** | 批次、有序、不阻塞 | 同一 channel 依到達順序，一次最多 `min(max, caps().max_burst)`；回傳 0 代表目前沒有封包。 |
| **C4** | TX 所有權 | `tx_acquire(len)` 取得 buffer（`data == nullptr` 代表背壓）→ 原地寫 → `tx_commit(slot, len)` 排隊（`len = 0` 代表放棄）→ `tx_flush()` 按門鈴，依 commit 順序上線。完成後 buffer 回到 free pool。 |
| **C5** | 時戳 | 每個 `RxPacket` 帶 `ts_ns` 與 `TimestampSource`（`SOFTWARE_POLL` / `KERNEL_SOFTWARE` / `NIC_HARDWARE` / `SIMULATED`）。計算 `Lwire` 時不得混用不同來源。 |
| **C6** | 建構後零配置、無例外 | 以 `AllocationGuard` 驗證。 |

### 6.2 後端

| 後端 | 零拷貝 RX / TX | Bypass | 時戳 | max burst | 說明 |
| :--- | :--- | :--- | :--- | :--- | :--- |
| `InMemoryZcTransport` | ✅ / ✅ | — | SIMULATED | 32 | 程序內描述子 ring，決定性。 |
| `ShmZcTransport` | ✅（原地借出）/ ✅ | — | SOFTWARE_POLL | 可設定 | 跨程序 `ShmBytePipe`：`peek_at` 原地借出記錄；可亂序歸還，但讀取游標只依序前進（`release_to`）。 |
| `PosixZcTransport` | ❌（一次 kernel 複製）/ ❌ | — | SOFTWARE_POLL | 32 | UDP（MD）+ TCP（回報 / 下單）。 |
| `MockEfViTransport` | ✅ / ✅ | ✅（mock） | NIC_HARDWARE | 16 | posted RX ring + event queue；TX 完成事件每 8 筆一批。 |
| `MockDpdkTransport` | ✅ / ✅ | ✅（mock） | NIC_HARDWARE | 32 | `rte_mempool` mbuf 模型；flush 時回收 TX。 |
| `MockAfXdpTransport` | ✅ / ✅ | ✅（mock） | NIC_HARDWARE | 64 | UMEM frame + fill / RX / TX / completion 四個 ring；free pool 空時才回收 completion。 |

`test_phase4_transport_contract` 驗證以下幾點：

- 4 個描述子後端逐條通過 C1–C6。
- 同一份錄製工作負載經過任一後端驅動管線，SHA-256 都等於 golden。
- SHM 後端可以亂序歸還。
- SHM 與 POSIX 兩條管線的輸出位元一致。

### 6.3 API 對照：契約 ↔ ef_vi / DPDK / AF_XDP

| 契約操作 | Solarflare `ef_vi` | DPDK | Linux `AF_XDP`（libxdp） |
| :--- | :--- | :--- | :--- |
| 建構：註冊 buffer | `ef_memreg_alloc` + `ef_vi_alloc_from_pd` | `rte_pktmbuf_pool_create` + `rte_eth_rx_queue_setup` | `xsk_umem__create`（UMEM）+ `xsk_socket__create` |
| 預先張貼 RX buffer | `ef_vi_receive_init` + `ef_vi_receive_push` | PMD 自動從 mempool 補 | `xsk_ring_prod__reserve` / `__submit`（fill ring） |
| `rx_burst` | `ef_eventq_poll` → `EF_EVENT_TYPE_RX` | `rte_eth_rx_burst` | `xsk_ring_cons__peek`（RX ring）+ `xsk_umem__get_data` |
| `RxPacket::ts_ns`（NIC_HARDWARE） | `ef_vi_receive_get_timestamp`（RX prefix） | `rte_mbuf_timestamp` dynfield / `rte_eth_read_clock` | XDP RX metadata（`bpf_xdp_metadata_rx_timestamp`） |
| `rx_release` | 把 buffer 重新 `ef_vi_receive_init` / `_push` | `rte_pktmbuf_free`（或 `_bulk`） | `xsk_ring_cons__release` + 把 frame 放回 fill ring |
| `tx_acquire` | 從自有 TX buffer pool 取（已 memreg） | `rte_pktmbuf_alloc` | 從 UMEM free list 取 frame + `xsk_ring_prod__reserve`（TX ring） |
| `tx_commit` | `ef_vi_transmit_init`（排描述子，不按門鈴） | 放入本地 burst 陣列 | 填 `xsk_ring_prod__tx_desc` |
| `tx_flush` | `ef_vi_transmit_push` | `rte_eth_tx_burst` | `xsk_ring_prod__submit` + `sendto(fd, …, MSG_DONTWAIT)` 喚醒 |
| TX 完成回收 | `ef_eventq_poll` → `EF_EVENT_TYPE_TX` + `ef_vi_transmit_unbundle` | PMD 在 tx_burst 內回收 / `rte_eth_tx_done_cleanup` | `xsk_ring_cons__peek`（completion ring） |
| C2 丟包計數 | `EF_EVENT_TYPE_RX_DISCARD` / NIC 統計 | `rte_eth_stats.imissed` / `rx_nombuf` | `XDP_STATISTICS`：`rx_dropped`、`rx_fill_ring_empty_descs` |

### 6.4 M3 量到的抽象成本

> mock 後端的數字是**抽象層本身的成本**（描述子 ring 操作 + 模擬 DMA 複製 64 B），不是真實 NIC 的成本。

| 後端 | RX burst=1 | RX burst=32 | TX 逐筆（acquire + 寫 + commit + flush） |
| :--- | :--- | :--- | :--- |
| in-memory | 3.94 ns/包 | 4.64 ns/包 | 9.70 ns/frame |
| mock-ef_vi | 3.87 | 2.29 | 11.61 |
| mock-dpdk | 3.91 | 4.59 | 10.86 |
| mock-af_xdp | 3.99 | 4.55 | 10.05 |
| SHM（跨程序零拷貝借出） | 6.03 | 6.58 | — |
| POSIX UDP loopback | 單向 P50 **10.0 µs** / P99 16.2 µs / P99.9 25.0 µs | | |

抽象層每包 2–12 ns，與 POSIX loopback 的 10 µs 相差約 1,000 倍。這說明真正的成本在 kernel 路徑，而這正是 bypass 要省掉的部分。

---

## 七、測試與驗證

| 測試 | 內容 |
| :--- | :--- |
| `test_phase4_open_loop`（8 項） | 固定速率排程精確且不漂移；Poisson 決定性且 CV ≈ 1；Sparse Burst 結構正確；CO 模擬（上表）；飽和；零配置；硬體時鐘；HDR 輸出格式。 |
| `test_phase4_dry_run` | `dry_run` 前後 frame 數 / bytes / OMS / 風控 / 委託簿 / 序號快照完全相同；每 1 / 7 / 64 frame 穿插 `dry_run` 的重播 SHA-256 等於 golden；零配置；畸形輸入不崩潰。 |
| `test_phase4_transport_contract` | 4 描述子後端 C1–C6；6 後端管線位元一致。 |
| `test_phase4_microopt_equivalence` | 16 種開關組合 × 2 seed 等於 golden digest（`e74372af…`、`7ac6e298…`）；30 萬次隨機 OMS 操作 4 變體 0 差異；解碼 hint / two-pass fuzz；偽共享變體計數精確。 |
| `test_phase4_node_drills` | 真實 `llts_node`：40 次急停 0 逾時；殺策略 2 次 restarts = 2；`--md-rate 100000` 至少 2 秒，超過 10 萬筆訊息及 1 萬個樣本後凍結並排空，`unexplained = 0`。 |

**Debug（ASan + UBSan）24/24、TSan（`halt_on_error=1`）24/24、Release 24/24，三種組態皆 0 compiler warnings。**

---

## 八、這一階段抓到的坑

1. **對帳一開始不閉合。** soak 顯示大量「未解釋遺失」。原因是 A/B 仲裁器做 Snapshot 重同步時，序號直接跳到 Snapshot 位置，被跳過的訊息沒有計入任何計數器。新增 `snapshot_skipped_msgs` 後，10 分鐘 3 億筆的帳逐筆閉合。
2. **產生器自己製造了延遲。** exchange-sim 在 idle 時 sleep，醒來就落後排程，開迴路延遲（正確地）把這段算進去，但這不是被測系統的錯。改成 md-rate 模式下 exchange-sim 與 md-gw 一律忙等，其他程序維持預設模式，避免超額訂閱。
3. **`GwOrderView` 只插不刪。** 10 分鐘會超過 32,768 筆容量。改為終態單 2 秒後以 backward-shift 刪除（10 分鐘共刪 388,769 + 22,025 筆）。
4. **「晚起跑比例」98%。** 一開始只要實際起跑時間 ≠ 排程時間就算晚，但兩者幾乎總差幾個 tick。改為晚超過 1 µs 才算。
5. **OMS 隨機差分測試覆蓋太淺。** 部位限額太緊，在途單最多只有 16 筆，開放定址表的 backward-shift 根本沒被觸發。放寬限額並調整操作比例後，在途單達 512 筆。

---

## 九、macOS 限制與未完成項目（誠實清單）

| 路線圖項目 | 狀態 | 原因 / 下一步 |
| :--- | :--- | :--- |
| `isolcpus` / `nohz_full` / C-states / NUMA / HugePages / `SystemHealthChecker` | **未做** | macOS 沒有這些機制，也無法綁核（`thread_policy_set` 的 affinity tag 在 Apple Silicon 上被忽略）。 |
| `perf` / `perf c2c` / `osnoise` | **未做** | Linux 專屬。M3 上只能用 Instruments，本階段沒有引用它的數字。 |
| LTO / PGO | **未做** | 時間優先給 A/B 方法論。單變量微調都沒過門檻，表示目前的瓶頸不在編譯器層級的小差異。 |
| `AF_XDP` 較 Socket 降 60%+、`ef_vi` < 2 µs wire-to-wire | **未做** | 需要 Linux 實體機 + 支援 XDP zero-copy 的網卡 / Solarflare 網卡 + 硬體時戳。已完成介面契約、3 個 mock、API 對照表與一致性測試，換成真實後端時只需實作同一個 concept。 |
| Sparse Burst P99.9/P50 < 2.5–3× | **未達成** | 見第四節：tick 量化與混合 frame 成本，連持續熱參考都是 12.9×。`dry_run` 讓首筆 P99 降 5.5×。 |
| 微調通過 Astra 門檻 | **0 / 4 通過** | 全部如實回退，見第五節。 |
| `--spin` 下急停 P99 ≤ 1 ms、殺策略劣化 ≤ 20% | **未達成** | 預設模式皆達成；`--spin` 受 macOS 排程限制（第三節）。 |
| `Lapp` / `Lwire` 區分 | 部分 | 本頁所有數字都是 `Lapp`（軟體時戳）。`TimestampSource` 已在契約中強制區分來源。 |

---

## 十、如何重現

```bash
cmake -S . -B build-release -G Ninja -DCMAKE_BUILD_TYPE=Release && cmake --build build-release
ctest --test-dir build-release --output-on-failure                # 24/24
./build-release/bench_phase4                                       # 本頁第二、四、五、六節 + 第三節的 30 秒版
./build-release/bench_phase4 --sections 4 --trials 15              # 只跑 A/B，加大輪數
./build-release/llts_node supervisor --md-rate 420000 --quote-interval-us 2000 --duration-ms 600000   # 3.1
./build-release/llts_node supervisor --duration-ms 500 --kill-drill 1000                              # 3.2
./build-release/llts_node supervisor --duration-ms 500 --strategy-kill-drill 10                       # 3.3
```

相關文件：[Phase 3 報告](/roadmap/phase-3)｜[各階段實測報告索引](/roadmap/reports#phase-4)｜[路線圖與量測尺規](/roadmap/phases)
