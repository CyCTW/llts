# Phase 4 學習筆記與實戰報告：開迴路壓測、`dry_run` Cache Warming、單變量 A/B、Kernel-Bypass 傳輸抽象

> **環境快照**：Apple M3（8 Cores = 4P + 4E, ARM64 / ARMv8.6-A, macOS Darwin 27.0.0）｜OS Page Size = **16,384 B**｜Cache Line = **128 B**｜`cntfrq_el0` 回報 1 GHz，計數器實際更新量子 ≈ **41.67 ns**｜Apple Clang（C++23, `-fno-exceptions -fno-rtti`）｜CMake + Ninja
>
> 線上完整版（含全部表格與 ef_vi / DPDK / AF_XDP API 對照表；唯一事實來源見 [`website/roadmap/phase-4.md`](../website/roadmap/phase-4.md)）：<https://cyctw.github.io/llts/roadmap/phase-4>

Phase 4 的路線圖主題是「OS 調優與 Kernel Bypass」，但其中大部分（`isolcpus`、綁核、HugePages、`AF_XDP`、DPDK、`ef_vi`）只能在 Linux 實體機上做。這份筆記記錄在 M3 上能誠實完成的部分：

- 把量測方法做對：開迴路壓測器。
- 補量 Phase 3 留下的 3 個待量測項目。
- 驗證冷快取暖機。
- 用嚴格 A/B 檢驗熱路徑微調，結果大多沒用，全部如實回退。
- 把 kernel-bypass 的介面契約先定下來。

---

## 一、新增檔案

| 類別 | 檔案 |
| :--- | :--- |
| 壓測器 | `include/llts/loadgen/open_loop.hpp`、`recorded_workload.hpp` |
| 傳輸抽象 | `include/llts/net/zero_copy_transport.hpp` |
| 效能實驗 | `include/llts/perf/false_sharing.hpp` |
| 修改 | `trading_pipeline.hpp`（`dry_run`、`HotPathTuning`）、`order_state_machine.hpp`（`evaluate_new`、branchless、key SoA）、`itch_codec.hpp` / `moldudp64_codec.hpp`（decode hints）、`l3_order_book.hpp`（`prefetch_order`）、`shm_ring.hpp`（`peek_at` / `release_to`）、`ab_feed_arbiter.hpp`（`snapshot_skipped_msgs`）、`node_control.hpp`、`apps/llts_node.cpp` |
| 測試 | `tests/test_phase4_open_loop.cpp`、`test_phase4_dry_run.cpp`、`test_phase4_transport_contract.cpp`、`test_phase4_microopt_equivalence.cpp`、`test_phase4_node_drills.cpp` |
| 基準 | `benchmarks/bench_phase4.cpp` |

---

## 二、重點與學到的事

### 1. Coordinated Omission 不是理論問題

同一次執行（固定 1 M/s，每 20 ms 卡 500 µs）：

| 觀點 | P99 |
| :--- | :--- |
| closed-loop 服務時間 | **501 ns** |
| 開迴路（排程時間起算） | **317 µs** |

兩者相差 630 倍。壓力掃描也一樣：12 M/s 時服務時間 P99.9 仍是 543 ns，開迴路 P99.9 已經是 49 µs。

**規則**：延遲一律從「排程時間」起算，產生器自己落後也要算進去。只有服務時間時，可以用 `recordValueWithExpectedInterval` 補樣本。測試裡，> 500 µs 的樣本 closed-loop 只看到 1 個，開迴路有 56 個，補樣本後約 50 個。

### 2. 對帳要能閉合，每一筆都得有去處

10 分鐘、3.05 億筆（50.9 萬筆/s）：

```text
generated 305,433,002 = forwarded 304,851,592 + gap-declared 35,624 + snapshot-skipped 545,786
```

第一次跑時出現大量「未解釋遺失」，原因是 Snapshot 重同步跳過的訊息沒有計數器。**一個看不見的計數器，就足以讓「0 遺失」無法被證明。**

Phase 6 併行重驗另找到結束時序問題。固定等待 300 ms 時，客戶單還可能產生新行情，md-gw 的統計也可能尚未發布。現在凍結兩種來源，透過 MoldUDP64 心跳揭露雙線尾端遺失，等上述等式成立才收尾。急停前也先等兩個出口都看見 ARMED。重現與並行壓測紀錄見 [Phase 6](phase6-learning-notes.md)。

### 3. 尾延遲是排程問題，不是程式問題

| 項目 | P50 / 主要結果 | 尾端 |
| :--- | :--- | :--- |
| soak 開迴路延遲 | P50 1.0 µs | P99 29.6 µs / P99.9 479 µs / max 62 ms |
| 急停（預設模式） | P99 64.5 µs ✅ | — |
| 急停（`--spin`） | P50 0.9 µs | P99 1.53 ms ❌ |
| 殺策略時他策略 P99（預設模式） | +0.6% / −1.2% ✅ | — |
| 殺策略時他策略 P99（`--spin`） | P50 不變 | P99 +84% / +50% ❌ |

規律是：P50 好、P99 以後差，而且忙等程序越多越差。macOS 無法綁核，被搶佔的程序要等下一個時槽才會動。這些數字要等到 Linux `isolcpus` 上才有意義。

### 4. `dry_run` 有效，但「P99.9/P50 < 3×」在 M3 上量不準

靜默 50 ms 的突發，首筆延遲：

| 情境 | 首筆 P50 | 首筆 P99 |
| :--- | :--- | :--- |
| sleep 情境，不暖機 | 2,815 ns | 11.1 µs |
| sleep 情境，每 20 µs `dry_run` 一次 | **501 ns** | **2.0 µs** |

`dry_run` 單次 33 ns，不改狀態、不送單，SHA-256 不變。

但比值門檻沒過：最佳 11.8×，連持續熱的參考也有 12.9×。原因有兩個：

- P50 只有 1–3 個 tick（42–125 ns），分母本身的量化誤差就很大。
- 工作負載混合了 MD 與 exec frame，兩者成本天生不同。

改進方向：比較「首筆 P99 vs 持續熱 P99」，或在 x86 TSC 上重量。

### 5. 大部分微調沒用：要誠實地回退

| 開關 | 吞吐變化 | 備註 |
| :--- | :--- | :--- |
| batch prefetch | −4.2% | |
| branchless risk | +0.4% | |
| OMS key SoA | +0.8% | CI 重疊 |
| decode hints | −0.7% | |
| 四個全開 | −3.6% | |

全部位元一致，也全部沒過「最差輪 P99.9 −20% 或吞吐 +30%」的門檻，所以 `DefaultTuning = BaselineTuning`。

學到的事：

- 工作集已在 L2 時，prefetch 只是多掃一遍。
- 分支本來就可預測時，branchless 反而做了更多事。
- 單筆延遲的解析度是 42 ns，小於一個 tick 的改善不可能讓 P99.9 過門檻。這時要靠吞吐（批次平均）判斷。

### 6. 偽共享實驗結果反直覺

| 游標排列 | M items/s |
| :--- | :--- |
| packed | 95.7（變異 76–117） |
| pad-64 | 37.7 |
| pad-128 | 38.1 |

最可能的解釋是 macOS 把兩個執行緒排到同一個 cluster，甚至同一核，共用快取行反而變快。這不是推翻 padding 的證據，**沒有綁核的偽共享實驗不可信**。Phase 0 的 128 B padding 保留，等 Linux 上綁到兩個不同實體核再重量。

### 7. 先定契約，再接硬體

`ZeroCopyTransport` 的 C1–C6 是照 bypass API 的真實行為寫的：

- RX 借出 / 歸還；
- buffer 用完就丟包，不覆寫；
- 批次輪詢；
- TX acquire / commit / flush；
- 標明時戳來源；
- 建構後零配置。

POSIX / SHM / InMemory 三個真實後端加上 ef_vi / DPDK / AF_XDP 三個 mock，都通過同一套一致性測試，驅動管線得到的 SHA-256 相同。抽象層每包 2–12 ns，POSIX loopback 單向 10 µs，相差約 1,000 倍，省下的正是 kernel 路徑。

---

## 三、驗證

- Debug（ASan + UBSan）24/24、TSan（`halt_on_error=1`）24/24、Release 24/24，0 compiler warnings。
- 改單互斥後，20,000 步的兩個 seed 改為 `e74372af…`、`7ac6e298…`。16 種微調組合皆一致，`dry_run` 穿插與所有傳輸後端仍符合第一組基準。

## 四、沒做的事

- Linux 調校：`isolcpus` / `nohz_full` / HugePages / NUMA。
- `perf c2c` / `osnoise`、LTO / PGO。
- 真實 `AF_XDP` / DPDK / `ef_vi` 與硬體時戳的 `Lwire`。

這些都需要 Linux 實體機，契約與 mock 已就緒。
