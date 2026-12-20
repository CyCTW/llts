# Phase 0 學習筆記與底層實戰報告：奈秒地基、通用訊息、無鎖匯流排與黃金撤單競態

> **環境快照**：Apple M3（8 Cores, ARM64 / ARMv8.6-A, macOS Darwin 27.0.0）｜OS Page Size = **16,384 B (16 KB)**｜L1/L2 Cache Line = **128 B**｜`cntfrq_el0` = **1,000,000,000 Hz (1 GHz)**｜編譯器：Apple Clang 21.0.0（C++23, `-fno-exceptions -fno-rtti`）｜建置：CMake 3.30.1 + Ninja
>
> **唯一事實來源（BLD-05）**：本檔為離線摘要，完整且持續維護之版本見 [`website/roadmap/phase-0.md`](../website/roadmap/phase-0.md)（線上版：<https://cyctw.github.io/llts/roadmap/phase-0>）。

本筆記系統性記錄 Phase 0 每個底層基礎設施的**設計動機、硬體原理（特別針對 Apple Silicon ARM64 實戰陷阱）**，以及本機實測數據的深度解讀。

---

## 一、單一事實來源通用訊息格式（Canonical Format & Multi-Slot Spanning）

### 1.1 為什麼需要「邊界轉換、核心統一」？
在多市場交易系統中，ITCH、OUCH、FIX、SBE 與不同交易所的五檔快照各具格式。若讓策略或 OMS 直接耦合外部協定，每接一家交易所就得重寫重播器、風控與分析腳本。因此 LLTS 採用：
- **單一事實來源（SSOT）**：所有內部訊息定義於 [`schema/canonical_events.yaml`](../schema/canonical_events.yaml)，透過零第三方依賴的 Python 產生器 [`scripts/codegen/gen_schema.py`](../scripts/codegen/gen_schema.py) 同步生成：
  - C++ POD 標頭 [`include/llts/protocol/canonical_events.hpp`](../include/llts/protocol/canonical_events.hpp)（附帶每個欄位的 `offsetof`、`sizeof`、`std::is_trivially_copyable_v` 與 `std::is_standard_layout_v` 編譯期斷言）
  - Python 二進位解包/封包器 [`scripts/codegen/llts_events.py`](../scripts/codegen/llts_events.py)
- **編譯期 Schema 雜湊（`kSchemaHash`）**：對正規化後的所有欄位型別、大小、偏移與列舉值計算 64-bit SHA-256 截斷雜湊（當前為 `0x37A4B33CBD514DA8`），同步嵌入 C++、Python 與 Ring 標頭；只要有任何一 byte 的版面變動，舊版消費者或重播檔會立刻於啟動期報錯，徹底杜絕「靜默錯解」。
- **零隱式填充（Zero Implicit Padding）**：產生器在計算佈局時會嚴格檢查每個欄位是否自然對齊且無尾端隱式填充，確保 C++ `memcpy` 寫出的二進位流與 Python `struct.Struct` 打包結果達到 **Byte-for-byte 100% 一致**（已由 `test_python_interop` 實測驗證 6 種事件共 576 Bytes 雙向零誤差）。

### 1.2 64B 基本槽與 256B 原生五檔跨槽幀（Multi-Slot Spanning）
- **一般事件（`slot_count = 1`，64 Bytes）**：`MarketDeltaEvent`、`OrderIntent`、`ExecutionReport`、`ControlCommand`、`HwAuditEvent`。
- **原生五檔快照（`slot_count = 4`，256 Bytes）**：`MarketBook5Snapshot` 一次承載買賣五檔 `PriceQty[5]`、有效檔位計數與遮罩（`bid_valid_mask`/`ask_valid_mask`）以及當包最新成交價量與總量摘要。**256 Bytes 剛好等於 2 條 Apple Silicon 128B Cache Lines**，寫入與讀取都不會產生跨行半殘修改。
- **防 Torn Book 旗標**：統一 24B `EventHeader` 內建 `FLAG_BATCH_CONT` 與 `FLAG_END_OF_PACKET`。當行情拆成多筆事件送達時，只要 `FLAG_BATCH_CONT` 置位，[`BookView`](../include/llts/core/book_view.hpp) 僅更新內部結構而不呼叫策略 `on_book()`，直到 `FLAG_END_OF_PACKET` 到達才一次性通知策略，杜絕策略讀到買賣倒掛（crossed）的撕裂委託簿。

---

## 二、Apple Silicon ARM64 計時實戰與兩大驚喜陷阱

在實作 [`include/llts/common/clock.hpp`](../include/llts/common/clock.hpp) 時，我們在真實 Apple M3 上踩到並驗證了**兩個極具價值的 ARM64 實戰細節**：

### 2.1 陷阱一：AArch64 Inline Assembly 中 `;` 是註解符號！
在 x86 彙編中常見 `"lfence; rdtsc"`，但在 Clang/LLVM 的 AArch64 彙編器中，**`;` 代表行尾註解**！若誤寫成：
```cpp
asm volatile("isb; mrs %0, cntvct_el0" : "=r"(v)); // 錯誤！mrs 會被整段註解掉！
```
編譯器只會輸出 `isb`，`v` 會殘留暫存器垃圾值！正確寫法必須使用換行 `\n\t`：
```cpp
asm volatile("isb\n\tmrs %0, cntvct_el0" : "=r"(v) :: "memory");
```

### 2.2 陷阱二：Apple M1/M2（24 MHz）vs Apple M3（ARMv8.6-A, 1 GHz）
在 Apple M1/M2 上，`cntfrq_el0` 為 `24,000,000 Hz`（每 tick `41.667 ns`），剛好等於 `mach_timebase_info()` 回傳的 `125/3`。
然而在 **Apple M3（ARMv8.6-A Enhanced Counter Virtualization）** 上實測發現：
- `cntfrq_el0` 已依 ARMv8.6 規範標準化為 **`1,000,000,000 Hz`（1 GHz = 1 ns/tick，底層硬體仍以 ~41.67 ns 步進更新）**；
- 但 macOS 為相容舊版 `mach_absolute_time()`，`mach_timebase_info()` 依然回傳 `125/3`！
若直接用 `mach_timebase_info` 去乘 `cntvct_el0`，時間會快 **41.67 倍**。正確做法是一律從 **`cntfrq_el0`** 計算 128-bit 無除法線性係數：
$$\text{mult} = \left\lfloor \frac{10^9 \cdot 2^{32} + f/2}{f} \right\rfloor, \qquad \text{ns} = \text{base\_ns} + \frac{(\text{ticks} - \text{base\_ticks}) \times \text{mult}}{2^{32}}$$
此公式在 M1/M2（24 MHz）、M3/M4（1 GHz）與 Linux ARM64 上皆 100% 精準，且熱路徑僅需一次 `mul` + `umulh` + `add`，完全無除法指令。

---

## 三、Cache Line（128B）、False Sharing 與 Apple Silicon 16KB Magic Ring Buffer

### 3.1 為什麼要 `alignas(128)` + Cached Remote Index？
Apple Silicon 的 L1/L2 Cache Line 為 **128 Bytes**（x86-64 雖為 64B，但硬體相鄰行預取器常一次抓 128B）。
在 SPSC Ring 中，若 `write_idx_` 與 `read_idx_` 緊鄰在同一條 128B Cache Line 上，生產者每次更新 `write_idx_` 都會透過快取一致性協定（MESI/MOESI）讓消費者核心的整條 Cache Line 失效（Invalidation），造成劇烈的 **Cache Line Ping-Pong（False Sharing）**。
解法有兩層：
1. **空間隔離**：以 `alignas(128)` 將生產者私有熱變數（`write_idx_`、`cached_read_idx_`）與消費者私有熱變數（`read_idx_`、`cached_write_idx_`）徹底分置於不同 Cache Line。
2. **時間批次（Cached Index）**：生產者僅在本地快取顯示「可能已滿」時，才跨核 `acquire` 讀取一次對端的 `read_idx_`；消費者同理。這將跨核一致性流量降低 1–2 個數量級。

### 3.2 Magic Ring Buffer（虛擬記憶體雙倍鏡像）解決 256B 跨尾端折返
對於 4 槽（256B）的 `MarketBook5Snapshot`，若它剛好寫在 256 槽 Ring 的第 254 槽，前 128B 落在尾端、後 128B 必須折返至第 0 槽。傳統做法得拆成兩次 `memcpy` 或插入浪費空間的 Padding。
Apple Silicon 的 OS Page Size 剛好是 **16,384 Bytes = 256 × 64B Slots**！我們在 [`include/llts/memory/mirrored_buffer.hpp`](../include/llts/memory/mirrored_buffer.hpp) 透過 macOS 的 `mach_vm_allocate(2 * size)` + `mach_vm_remap(..., VM_FLAGS_FIXED | VM_FLAGS_OVERWRITE, copy=FALSE)`（Linux 對應 `memfd_create` + `mmap`），將同一塊物理記憶體連續映射至相鄰的兩個虛擬位址區間 `[base, base + size)` 與 `[base + size, base + 2*size)`：
- 寫入 `base + size - 64` 連續 256 Bytes 時，後 192 Bytes 會由硬體 MMU 自動透明寫入物理開頭 `[0, 192)`；
- 消費者 `peek()` 直接回傳 `const MarketBook5Snapshot*`，達成**跨尾端 100% 零拷貝、無分支、無撕裂**！
- 若容量非頁倍數或環境不支援重映射，[`SpanningSpscRing`](../include/llts/memory/spsc_ring.hpp) 亦內建自動寫入 `PaddingEvent` 的安全回退路徑（單元測試已同時驗證兩種模式）。

### 3.3 ARM64 弱記憶體序與 SPMC 無反壓防撕裂（TSan 零競態）
相較 x86-64 的強記憶體模型（TSO），ARM64 允許 `Store-Store`、`Load-Load` 與 `Store-Load` 重排。
在 [`SpmcSequencedRing`](../include/llts/memory/spmc_ring.hpp) 中，生產者絕不可被慢消費者反壓（必須無條件覆寫舊槽）。為了在 **ARM64 弱序 + 慢消費者被套圈（Overrun）** 情境下同時做到零撕裂與 C++23 / TSan 零 Data Race：
- 每個 64B 槽由 8 個 `std::atomic<uint64_t>` 組成（熱路徑以 `memory_order_relaxed` 讀寫，ARM64 編譯為單純 `LDR`/`STR`，無額外屏障指令）；
- 生產者寫入 payload **之前**先推進 `writing_slot_` 並執行 `std::atomic_thread_fence(std::memory_order_seq_cst)`，寫完後以 `memory_order_release` 發布 `committed_slot_`；
- 消費者先 `acquire` 讀 `committed_slot_`、讀取完整 payload 後，再執行 `std::atomic_thread_fence(std::memory_order_seq_cst)` 並回查 `writing_slot_` 與 `producer_epoch_`。所有消費者動作均為**純讀取（Zero RMW）**，不會造成多消費者間的 Cache Line 互搶；一旦被套圈則回傳 `Status::OVERRUN` 由消費者呼叫 `seek_to_latest()` 安全重同步。

---

## 四、Day-1 黃金撤單競態歷程與確定性重播

在 [`include/llts/core/oms_risk.hpp`](../include/llts/core/oms_risk.hpp) 與 [`tests/test_golden_and_determinism.cpp`](../tests/test_golden_and_determinism.cpp) 中，我們從 Day-1 即落實了交易系統最容易出事故的三大不變量：
1. **禁止送單函式內遞迴回報**：`MiniMatchingEngine::submit_order()` 與 `cancel_order()` 絕不直接呼叫 OMS/策略，所有 `ExecutionReport` 一律送入顯式排程佇列（`EventQueue`）於下一事件邊界派發，避免狀態機重入破壞不變量。
2. **最壞在途曝險預留（Worst-Case Reservation）**：送出 `CANCEL` 進入 `PENDING_CANCEL` 時**嚴禁提前釋放買單額度**（`pending_buy_qty` 維持 `6`）；即使撤單在途期間又成交 2 股，仍正確扣除曝險至 `4`，直到收到確定終態 `CANCELED` 才將剩餘 `4` 股歸零。
3. **`exec_id` 冪等去重 + 任意邊界崩潰重播**：固定容量開放定址雜湊表（零動態配置）即時濾除重送的第二筆成交回報；模擬在 **7 個事件邊界的每一個點之後**崩潰並重播 Journal（以 `replaying = true` 抑制重複送新單至交易所），每次復原均精確得到：
   - 持倉 **`+6`**、未成交量 **`0`**、未釋放掛單額度 **`0`**、模擬交易所總計僅收到 **`1`** 張新單、且 OMS 帳本雜湊與無崩潰基準 **100% Bit-identical**。

---

## 五、本機實測 Microbenchmark 數據與解讀（Apple M3, Release `-O3 -mcpu=native`）

### 5.1 False Sharing 對照實驗（64B `MarketDeltaEvent`, Capacity = 4096）
| 組別 | 跨核吞吐 (M msgs/s) | 單向延遲 P50 | P90 | P99 | P99.9 |
| :--- | :---: | :---: | :---: | :---: | :---: |
| **Naive**（同 Cache Line, 無快取索引） | `21.80 M/s` | `83 ns` | `83 ns` | `104 ns` | `104 ns` |
| **Optimized**（`alignas(128)` + cached index） | **`31.56 M/s`** | **`41 ns`** | `62 ns` | `62 ns` | `62 ns` |
| **改善幅度** | **`1.45×`** | **`2.02×` 降低** | `1.34×` | `1.68×` | `1.68×` |

> **數據解讀**：
> 1. 優化後單向跨核延遲 **P50 = 41 ns**（達標 `< 50 ns` 門檻）且 **P99.9 穩定鎖定在 62 ns**，吞吐超過 `31M/s`（達標 `> 20–30M/s`）。
> 2. 延遲數值落在 `41 / 62 / 83 / 104 ns` 等約 `20.8 ns` 的離散階梯上，這正好印證了 Apple M3 `cntvct_el0` 底層硬體時鐘以 `24 MHz`（`41.67 ns`）為最小解析度，取 Ping-Pong `RTT / 2` 後最小刻度即為 `20.83 ns`！

### 5.2 SPSC Spanning（16KB Magic Ring）與 SPMC（1P + 2C）實測
| 測試項目 | 模式 / 大小 | 吞吐 (M msgs/s) | 有效頻寬 | 1-Way P50 / P99 / P99.9 | 消費者備註 |
| :--- | :---: | :---: | :---: | :---: | :--- |
| **`SpanningSPSC` 64B (1 slot)** | Magic Ring (`mirrored=1`) | **`72.55 M/s`** | `4.64 GB/s` | `62 / 83 / 83 ns` | 零拷貝 `peek()` |
| **`SpanningSPSC` 256B Book5 (4 slots)** | Magic Ring (`mirrored=1`) | **`88.58 M/s`** | **`22.68 GB/s`** | **`42 / 83 / 104 ns`** | 跨 16KB 頁尾零拷貝 |
| **`SpmcSequencedRing` 64B** | 1P + 2C (`mirrored=1`) | **`23.34 M/s`** | `1.49 GB/s` | — | 雙消費者各全收 3M 筆, `0 overrun` |
| **`SpmcSequencedRing` 256B Book5** | 1P + 2C (`mirrored=1`) | **`11.96 M/s`** | `3.06 GB/s` | — | 雙消費者各全收 2M 筆, `0 overrun` |

> **數據解讀**：16KB Magic Ring 完整常駐 Apple M3 L1D 快取（128–192 KB），且 256B 的 `MarketBook5Snapshot` 恰好對齊 **2 條完整 128B Cache Line**，搭配零拷貝 `peek()` 讓跨核頻寬飆升至 **`22.68 GB/s`**！SPMC 在每次發布含 `seq_cst` 屏障與原子寫入保護下，依然維持 `11.96–23.34 M/s` 發布吞吐且兩名消費者完全零丟包。

### 5.3 HardwareClock、AsyncBinaryLogger 與 1,000 萬次零配置驗證
| 指標項目 | 本機實測數據 | 工程意義 |
| :--- | :--- | :--- |
| `cntvct_el0` 裸讀 (`read_ticks`) | **`0.26 ns/call`**（1,000 萬次） | 單週期管線化系統暫存器讀取 |
| `HardwareClock::now_ns()` (`__uint128_t`) | **`0.81 ns/call`**（1,000 萬次） | 較 `clock_gettime(CLOCK_MONOTONIC_RAW)`（`13.61 ns/call`）快 **`16.8×`** |
| 50 ms 線性校準精準度 | `ref=50,000,000 ns` vs `hw=50,000,043 ns` | 誤差僅 **`+0.86 ppm`**（落於單一 41.67 ns 硬體刻度內） |
| `AsyncBinaryLogger` 快路徑 `log()` | **`51.38 M/s` (`19.46 ns/call`)** | `P50 = 0 ns`（< 1 硬體刻度）、`P99 = 125 ns`；背壓時自動計數丟棄不阻塞熱路徑 |
| **1,000 萬次熱路徑全流程零配置驗證** | **`AllocationGuard new_count = 0`** | 耗時 `0.076 s`（**`7.61 ns/iter`**），涵蓋時鐘、物件池、Magic Ring 64B/256B、五檔委託簿、定點金額與直方圖 |

---

## 六、測試驗證矩陣總覽

| 建置組態 | 啟用工具 | 執行項目 | 結果 |
| :--- | :--- | :--- | :---: |
| **`Debug`** | ASan + UBSan | 全部 5 組測試（含 100 萬事件 × 10 次重播、黃金撤單競態每邊界崩潰復原、C++↔Python 互通） | **5/5 PASSED (0 warnings)** |
| **`TSan`** | ThreadSanitizer | SPSC 64B / Magic Ring 64B+256B / SPMC 1P+4C 刻意套圈 / AsyncBinaryLogger 多執行緒壓測 | **4/4 PASSED (0 data races)** |
| **`Release`** | `-O3 -mcpu=native` | 全部 5 組測試 + `bench_phase0` 完整微基準與 1,000 萬次零配置驗證 | **5/5 PASSED + 全部達標** |
