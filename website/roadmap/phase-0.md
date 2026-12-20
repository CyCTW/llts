# Phase 0 實作與 Apple M3 實測學習筆記

<div class="llts-badge-row">
  <span class="llts-badge">狀態：已完成 ✅</span>
  <span class="llts-badge">Apple M3 · ARM64 / ARMv8.6-A</span>
  <span class="llts-badge">C++23 (-fno-exceptions -fno-rtti)</span>
  <span class="llts-badge">ASan / UBSan / TSan 全綠</span>
</div>

> **實測環境快照**：Apple M3（8 Cores, ARM64 / ARMv8.6-A, macOS Darwin 27.0.0）｜OS Page Size = **16,384 B (16 KB)**｜L1/L2 Cache Line = **128 B**｜`cntfrq_el0` = **1,000,000,000 Hz (1 GHz)**｜編譯器：Apple Clang 21.0.0（C++23, `-fno-exceptions -fno-rtti`）｜建置：CMake 3.30.1 + Ninja

本章整理 Phase 0（地基、計時、通用二進位協定、無鎖匯流排與 Day-1 黃金撤單競態）的**實際程式碼架構、Apple Silicon 底層踩坑實錄、完整 Microbenchmark 數據與多組態 Sanitizer 驗證結果**。

---

## 一、Phase 0 實作模組總覽

Phase 0 在不依賴任何第三方 C++ 函式庫的前提下，以純 C++23 與零依賴 Python 程式碼產生器建立完整地基：

| 模組分類 | 關鍵檔案 | 核心職責與工程特性 |
| :--- | :--- | :--- |
| **通用二進位協定 (SSOT)** | `schema/canonical_events.yaml`<br>`scripts/codegen/gen_schema.py`<br>`include/llts/protocol/canonical_events.hpp`<br>`scripts/codegen/llts_events.py` | 單一事實來源同步產出 C++23 POD 標頭與 Python `struct` 編解碼器；內建編譯期 `kSchemaHash = 0x37A4B33CBD514DA8` 與每欄位 `offsetof`/`sizeof` 靜態斷言。 |
| **時鐘與定點價格** | `include/llts/common/clock.hpp`<br>`include/llts/common/fixed_point_price.hpp`<br>`include/llts/common/platform.hpp` | Apple Silicon `cntvct_el0` / x86 `rdtsc` 無除法 `__uint128_t` 線性校準時鐘；`int64_t` 定點價格與 `__int128` 溢位檢查名目運算；128B 快取行對齊常數與 `cpu_relax()`。 |
| **零配置與無鎖記憶體** | `include/llts/memory/mirrored_buffer.hpp`<br>`include/llts/memory/spsc_ring.hpp`<br>`include/llts/memory/spmc_ring.hpp`<br>`include/llts/memory/slab_pool.hpp`<br>`include/llts/memory/allocation_guard.hpp`<br>`src/allocation_guard.cpp` | `mach_vm_remap` 16KB 雙倍虛擬位址鏡像緩衝（Magic Ring Buffer）、`SpscRingBuffer`、`SpanningSpscRing`、`SpmcSequencedRing`、Generation-Handle `SlabObjectPool` 與全域 `operator new` 攔截守衛 `ScopedNoAlloc`。 |
| **確定性核心與黃金歷程** | `include/llts/core/book_view.hpp`<br>`include/llts/core/oms_risk.hpp`<br>`include/llts/core/matching_engine.hpp`<br>`include/llts/core/deterministic_runtime.hpp` | 支援 64B 增量與 256B 原生五檔快照的 `BookView`（含 `FLAG_BATCH_CONT` 防 Torn Book）、最壞在途曝險風控與 `exec_id` 冪等去重 OMS、非遞迴回報 `MiniMatchingEngine` 與單核確定性執行期。 |
| **遙測與基準測試** | `include/llts/telemetry/latency_histogram.hpp`<br>`include/llts/telemetry/async_binary_logger.hpp`<br>`benchmarks/bench_phase0.cpp` | 零配置對數分桶延遲直方圖、非阻塞二進位背景日誌器，以及完整 False Sharing / Magic Ring / SPMC / Clock / 1,000 萬次零配置壓測套組。 |

---

## 二、單一事實來源（SSOT）通用格式與 256B 五檔跨槽幀

### 2.1 YAML → C++23 / Python 零隱式填充程式碼生成
所有內部事件定義集中於 `schema/canonical_events.yaml`，由零第三方依賴的 `scripts/codegen/gen_schema.py` 同時生成 C++23 標頭與 Python 編解碼器：
- **編譯期 Schema 雜湊（`kSchemaHash`）**：對正規化後的所有欄位名稱、型別、大小、偏移與列舉值計算 64-bit SHA-256 截斷雜湊（當前值：`0x37A4B33CBD514DA8`），同步寫入 C++、Python 與 Ring 標頭；任何 1-byte 版面異動都會於啟動期立刻攔截，杜絕靜默錯解。
- **零隱式填充（Zero Implicit Padding）**：產生器驗證所有欄位皆自然對齊且無尾端隱式填充，並在 C++ 標頭自動注入 `sizeof`、`offsetof`、`std::is_trivially_copyable_v` 與 `std::is_standard_layout_v` 編譯期斷言。
- **雙語言 Byte-for-byte 互通實測**：`test_python_interop` 將 C++ 序列化產出的 **6 種事件共 576 Bytes** 餵入 Python 解碼器並反向重新打包，驗證達成 **100% Byte-for-byte 零誤差**。

### 2.2 64B 單槽事件與 256B 原生五檔跨槽幀（Multi-Slot Spanning）
- **5 類 64B 單槽事件（`slot_count = 1`）**：`MarketDeltaEvent`、`OrderIntent`、`ExecutionReport`、`ControlCommand`、`HwAuditEvent`。
- **1 類 256B 原生五檔快照（`slot_count = 4`）**：`MarketBook5Snapshot` 一次承載 5 檔買盤 `PriceQty[5]`、5 檔賣盤 `PriceQty[5]`、有效檔位數與遮罩（`bid_valid_mask` / `ask_valid_mask`）、交易所序號與時戳、最新成交價量、累計總成交量、總成交額與未平倉量。**256 Bytes 恰好對齊 2 條 Apple Silicon 128B Cache Line**，完整消滅跨行半殘讀寫。
- **防 Torn Book 批次邊界**：24B 統一 `EventHeader` 內建 `FLAG_BATCH_CONT`（`0x0002`）與 `FLAG_END_OF_PACKET`（`0x0001`）。`BookView` 在收到帶 `FLAG_BATCH_CONT` 的增量事件時僅更新內部檔位但不觸發策略回呼，直到 `FLAG_END_OF_PACKET` 抵達才一次性觸發 `on_book()`，徹底杜絕策略讀到買賣倒掛的撕裂委託簿。

---

## 三、Apple Silicon ARM64 計時實戰與兩大驚喜陷阱

在 Apple M3 上實作 `include/llts/common/clock.hpp` 時，我們直接踩中並徹底驗證了兩個教科書極少提及的 **ARM64 實戰陷阱**：

### 陷阱一：AArch64 Inline Assembly 中 `;` 是註解符號！
在 x86-64 慣例中常見 `"lfence; rdtsc"`，但在 Clang/LLVM 的 AArch64 彙編語法中，**`;` 代表行尾註解（Comment）**！

```cpp
// ❌ 致命錯誤：mrs %0, cntvct_el0 會被整段當成註解吃掉，v 殘留暫存器垃圾值！
asm volatile("isb; mrs %0, cntvct_el0" : "=r"(v));

// ✅ 正確寫法：必須使用換行符號 \n\t 分隔指令
asm volatile("isb\n\tmrs %0, cntvct_el0" : "=r"(v) :: "memory");
```

### 陷阱二：Apple M1/M2（24 MHz）vs Apple M3（ARMv8.6-A, 1 GHz）
在 Apple M1/M2 上，`cntfrq_el0` 為 `24,000,000 Hz`（每 tick `41.667 ns`），與 `mach_timebase_info()` 回傳的 `125 / 3` 一致。
但在 **Apple M3（ARMv8.6-A Enhanced Counter Virtualization）** 上實測發現：
- `cntfrq_el0` 已依 ARMv8.6 規範標準化為 **`1,000,000,000 Hz`（1 GHz = 1 ns/tick，底層硬體仍以 ~41.67 ns 步進更新）**；
- 然而 macOS 為相容舊版 `mach_absolute_time()`，`mach_timebase_info()` **依然回傳 `125 / 3`**！

若誤將 `mach_timebase_info` 套用於 `cntvct_el0`，計算出來的時間會憑空加快 **41.67 倍**！正確做法是一律以 `cntfrq_el0` 動態計算 128-bit 定點無除法係數：

```text
mult = floor((1_000_000_000 * 2^32 + freq / 2) / freq)
ns   = base_ns + (((ticks - base_ticks) * mult) >> 32)
```

此公式在 Apple M1/M2（24 MHz）、Apple M3/M4（1 GHz）與 Linux ARM64 上皆 100% 精準；熱路徑僅編譯為 `mul` + `umulh` + `add`，**零除法指令**，實測僅 **`0.81 ns/call`**（較 `clock_gettime(CLOCK_MONOTONIC_RAW)` 快 **16.8×**），50 ms 校準漂移僅 **`+0.86 ppm`**。

---

## 四、128B Cache Line、16KB Magic Ring Buffer 與 ARM64 弱記憶體序

### 4.1 `alignas(128)` + Cached Remote Index 消除 False Sharing
Apple Silicon 的 L1/L2 Cache Line 為 **128 Bytes**。在 SPSC Ring 中若 `write_idx_` 與 `read_idx_` 緊鄰於同一條 Cache Line，每次跨核寫入都會觸發 MESI/MOESI Cache Line Invalidation Ping-Pong：
1. **空間隔離**：以 `alignas(128)` 將生產者私有變數（`write_idx_`、`cached_read_idx_`）與消費者私有變數（`read_idx_`、`cached_write_idx_`）分配於完全獨立的快取行。
2. **時間批次（Cached Peer Index）**：生產者僅在本地快取顯示佇列可能滿溢時，才跨核 `acquire` 讀取一次對端 `read_idx_`（消費者同理），將跨核快取一致性流量降低 1–2 個數量級。

### 4.2 Apple Silicon 16KB OS Page `mach_vm_remap` Magic Ring Buffer
Apple Silicon macOS 的系統分頁大小剛好是 **`16,384 Bytes = 256 × 64B Slots`**！
`include/llts/memory/mirrored_buffer.hpp` 透過 `mach_vm_allocate(2 * size)` 預留連續雙倍虛擬位址空間，再呼叫 `mach_vm_remap(..., VM_FLAGS_FIXED | VM_FLAGS_OVERWRITE, copy = FALSE)` 將前半段實體頁鏡像映射到後半段 `[base + size, base + 2*size)`：
- 當 4 槽（256B）的 `MarketBook5Snapshot` 寫入第 255 槽（`base + size - 64`）時，後 192 Bytes 由 MMU 硬體透明折返寫入物理開頭 `[0, 192)`；
- 消費者 `peek()` 直接回傳連續線性指標 `const MarketBook5Snapshot*`，達成 **跨尾端 100% 零拷貝、無分支、無撕裂**！
- 若容量非頁倍數或不支援虛擬鏡像，`SpanningSpscRing` 亦提供自動插入 `PaddingEvent` 的安全回退路徑（兩種模式皆經單元測試覆蓋）。

### 4.3 ARM64 弱記憶體序與 SPMC 無反壓防撕裂（TSan 0 Data Races）
相較 x86-64 TSO，ARM64 允許 `Store-Store`、`Load-Load` 與 `Store-Load` 重排。在 `SpmcSequencedRing`（1 生產者對多消費者，**生產者絕不可被慢消費者反壓**）中，為同時滿足 ARM64 弱序零撕裂與 C++23 / ThreadSanitizer 零資料競態：
- 每個 64B 槽由 8 個 `std::atomic<uint64_t>` 構成（熱路徑採 `memory_order_relaxed` 編譯為單純 `LDR`/`STR`）；
- **生產者寫入順序**：先遞增 `writing_slot_` → 執行 `std::atomic_thread_fence(std::memory_order_seq_cst)` → 寫入完整 payload → `memory_order_release` 發布 `committed_slot_`；
- **消費者讀取順序（Zero RMW 純讀）**：`acquire` 讀 `committed_slot_` → 讀取 payload → 執行 `std::atomic_thread_fence(std::memory_order_seq_cst)` → 回查 `writing_slot_` 與 `producer_epoch_`；若發現寫入端已套圈覆蓋則回傳 `Status::OVERRUN`，由慢消費者呼叫 `seek_to_latest()` 安全重同步。

---

## 五、Day-1 黃金撤單競態（8 處崩潰邊界）與百萬事件確定性重播

`tests/test_golden_and_determinism.cpp` 完整驅動真實 `MiniMatchingEngine`、`OmsEngine` 與顯式非遞迴 `report_queue`，將以下 **7 筆關鍵事件時間軸** 於 **`k = 0 .. 7` 共 8 處崩潰邊界** 逐一注入崩潰重播：

```text
  [k=0] ──► (0) OrderIntent NEW Buy 10 @ 100.0000 (clord=101)     [Pos=0,  PendingBuy=10, PENDING_NEW]
  [k=1] ──► (1) ExecutionReport NEW_ACK (leaves=10)               [Pos=0,  PendingBuy=10, WORKING]
  [k=2] ──► (2) ExecutionReport PARTIAL_FILL (last=4, E1)         [Pos=+4, PendingBuy=6,  PARTIALLY_FILLED]
  [k=3] ──► (3) OrderIntent CANCEL (orig=101)                     [Pos=+4, PendingBuy=6,  PENDING_CANCEL ← 嚴禁提前釋放!]
  [k=4] ──► (4) ExecutionReport PARTIAL_FILL (last=2, E2) [競態]   [Pos=+6, PendingBuy=4,  PENDING_CANCEL]
  [k=5] ──► (5) ExecutionReport PARTIAL_FILL (last=2, E2) [重送]   [Pos=+6, PendingBuy=4,  exec_id 冪等濾除!]
  [k=6] ──► (6) ExecutionReport CANCELED (leaves=0, E3)           [Pos=+6, PendingBuy=0,  CANCELED (終態)]
  [k=7] ──► 完整終態驗證
```

**實測驗證結果**：
- **8/8 崩潰邊界復原 100% 通過**：以 `FLAG_REPLAY` 重播 `[0, k)`（抑制重複對外送單）並接續處理 `[k, 7)`，每一次復原均精確得到：持倉 **`+6`**、未成交餘量 **`0`**、在途保留曝險 **`0`**、重複 `exec_id` 攔截 **`1`**、交易所累計收到新單 **`1`**、且 OMS `state_hash()` 與無崩潰基準 **100% Bit-identical**。
- **100 萬事件 × 10 次重播 100% Bit-identical**：`DeterministicRuntime` 以 SplitMix64 產生 1,000,000 筆確定性事件流連跑 10 輪，橫跨 `BookView`、OMS 帳本、持倉與撮合引擎之最終雜湊完全一致。

---

## 六、Apple M3 完整 Microbenchmark 數據表（Release `-O3 -mcpu=native`）

### 6.1 False Sharing 對照實驗（64B `MarketDeltaEvent`, Capacity = 4096）

| 實作組別 | 跨核吞吐 (M msgs/s) | 1-Way P50 | P90 | P99 | P99.9 |
| :--- | :---: | :---: | :---: | :---: | :---: |
| **Naive**（`write_idx` / `read_idx` 同 Cache Line，無快取索引） | `21.80 M/s` | `83 ns` | `83 ns` | `104 ns` | `104 ns` |
| **Optimized**（`alignas(128)` + cached remote index） | **`31.56 M/s`** | **`41 ns`** | `62 ns` | `62 ns` | **`62 ns`** |
| **相對改善幅度** | **`1.45×` 提升** | **`2.02×` 降低** | `1.34×` | `1.68×` | **`1.68×`** |

::: tip 為何實測延遲落在 `41 / 62 / 83 / 104 ns` 等離散階梯？
Apple M3 的 `cntvct_el0` 雖然對外標準化為 1 GHz，但底層硬體時鐘實際以 `24 MHz`（每刻度 `41.67 ns`）步進；Ping-Pong 單向延遲取 `RTT / 2`，因此最小量測解析度正好是 **`20.83 ns`**！優化組 P50 落在 `41 ns`（達標 `< 50 ns`）且 P99.9 穩鎖 `62 ns`，證明幾乎完全消除跨核毛刺。
:::

### 6.2 16KB Magic Ring `SpanningSPSC` 與 `SpmcSequencedRing`（1P + 2C）實測

| 基準項目 | 配置與模式 | 跨核吞吐 | 有效頻寬 | 1-Way P50 / P99 / P99.9 | 備註 |
| :--- | :---: | :---: | :---: | :---: | :--- |
| **`SpanningSPSC` 64B (1 slot)** | 16KB Magic Ring (`mirrored=1`) | **`72.55 M/s`** | `4.64 GB/s` | `62 / 83 / 83 ns` | 零拷貝 `peek()` |
| **`SpanningSPSC` 256B Book5 (4 slots)** | 16KB Magic Ring (`mirrored=1`) | **`88.58 M/s`** | **`22.68 GB/s`** | **`42 / 83 / 104 ns`** | 2×128B 對齊、跨 16KB 頁尾零拷貝 |
| **`SpmcSequencedRing` 64B** | 1P + 2C (`mirrored=1`) | **`23.34 M/s`** | `1.49 GB/s` | — | 雙消費者各全收 3M 筆，`0 overrun` |
| **`SpmcSequencedRing` 256B Book5** | 1P + 2C (`mirrored=1`) | **`11.96 M/s`** | `3.06 GB/s` | — | 雙消費者各全收 2M 筆，`0 overrun` |

> **數據解讀**：16KB Magic Ring 完整常駐 Apple M3 L1D 快取（128–192 KB），而 256B 的 `MarketBook5Snapshot` 恰好對齊 **2 條完整 128B Cache Line**，配合零拷貝 `peek()` 讓跨核有效資料頻寬高達 **`22.68 GB/s`**。

### 6.3 時鐘、背景二進位日誌與 1,000 萬次零配置熱路徑驗證

| 指標項目 | Apple M3 實測結果 | 驗收門檻與工程意義 |
| :--- | :--- | :--- |
| `cntvct_el0` 裸讀 (`read_ticks()`) | **`0.26 ns/call`**（1,000 萬次） | 單週期管線化系統暫存器讀取 |
| `HardwareClock::now_ns()` (`__uint128_t`) | **`0.81 ns/call`**（1,000 萬次） | 較 `clock_gettime(CLOCK_MONOTONIC_RAW)`（`13.61 ns/call`）快 **`16.8×`** |
| 50 ms 線性校準精度 | `ref = 50,000,000 ns` vs `hw = 50,000,043 ns` | 漂移僅 **`+0.86 ppm`**（落於單一 41.67 ns 硬體刻度內） |
| `AsyncBinaryLogger` 快路徑 `log()` | **`51.38 M/s` (`19.46 ns/call`)** | `P50 = 0 ns`（< 1 硬體刻度）、`P99 = 125 ns`；滿佇列自動計數丟棄絕不阻塞快路徑 |
| **1,000 萬次全流程熱路徑零配置壓測** | **`AllocationGuard new_count = 0`** | 總耗時 `0.076 s`（**`7.61 ns/iter`**），完整串聯時鐘、`SlabObjectPool`、Magic Ring 64B/256B、`BookView`、`FixedPointPrice` 與 `LatencyHistogram` |

---

## 七、多組態測試驗證矩陣

| 建置組態 | 啟用檢查器 / 旗標 | 覆蓋測試範圍 | 實測結果 |
| :--- | :--- | :--- | :---: |
| **`Debug`** | AddressSanitizer + UndefinedBehaviorSanitizer | 全部 5 組測試（含 100 萬事件 × 10 次重播、黃金撤單競態 8 處崩潰復原、C++↔Python 576B 雙向互通） | **5/5 PASSED (0 warnings)** |
| **`TSan`** | ThreadSanitizer（ARM64 弱記憶體序驗證） | SPSC 64B / Magic Ring 64B+256B / SPMC 1P+4C 刻意套圈壓測 / `AsyncBinaryLogger` 多執行緒壓測 | **4/4 PASSED (0 data races)** |
| **`Release`** | `-O3 -mcpu=native -fno-exceptions -fno-rtti` | 全部 5 組測試 + `bench_phase0` 完整微基準與 1,000 萬次 `ScopedNoAlloc` 嚴格零配置驗證 | **5/5 PASSED + 全部達標** |

---

## 相關連結

- 返回 [各階段實測報告與學習紀錄索引](/roadmap/reports)
- 檢視 [Phase 0–6 學習路線、尺規與避坑指南](/roadmap/phases)
- 深入閱讀 [內部通用二進位訊息格式規格](/specs/canonical-protocol)
