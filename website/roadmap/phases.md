# Phase 0–6 實作學習路線、量測尺規與避坑指南

低延遲系統工程最大的陷阱，是**「在沒有建立正確性不變量與科學量測尺規之前，就盲目投入微調與硬體化」**。本章確立 LLTS 的量測方法論、貫穿全週期的 Day-1 黃金撤單競態測試、Phase 0 至 Phase 6 的量化晉級門檻，以及開工前必讀的 10 大避坑指南與進階學習資源。

---

## 一、嚴謹量測紀律（Measurement Discipline）

沒有正確尺規的基準測試只會產生自我欺騙的假象。LLTS 所有階段的性能驗證都必須嚴格遵守以下四條量測紀律：

### 1. 明確切分三個延遲口徑：`Lapp` vs `Lwire` vs `RTT`

| 口徑代號 | 定義起訖點 | 涵蓋內容 | 適用驗證環境 |
| :--- | :--- | :--- | :--- |
| **`Lapp`** *(應用內延遲)* | 應用層取得封包緩衝區 (`T0`) → 呼叫送出緩衝區完成 (`T5`) | Feed 解碼 + OrderBook 更新 + 策略運算 + Inline 風控 + OMS + 協定編碼 | macOS Apple Silicon / Linux 皆可精確量測（**核心比較相對加速比與尾延遲收斂度**） |
| **`Lwire`** *(線速端對端延遲)* | 網卡 RX MAC 硬體時戳 → 網卡 TX MAC 硬體時戳 | `Lapp` + NIC DMA + OS 網路協定棧（或 `AF_XDP` / DPDK / `ef_vi`）+ PCIe 往返 | Phase 4 原生 Linux 實體機（搭配 `SO_TIMESTAMPING` / PTP 或光纖分接 Tap） |
| **`RTT`** *(交易所往返延遲)* | 本機送出 `OrderIntent` → 本機收到對應 `NewAck` / `Fill` | `Lwire` + 傳輸網路雙程 + 交易所撮合引擎處理時間 | 搭配獨立程序 `exchange-sim` 或真實測試網端對端壓測 |

### 2. 開迴路負載產生器（Open-Loop Load Generator）防 Coordinated Omission
- **閉迴路（Closed-Loop）的盲區**：若測試程式寫成 `送 1 筆 → 等回報 → 再送下 1 筆`，一旦系統某次卡頓 5 ms，測試器就會「貼心地停下來等它」，導致這 5 ms 內原本應該排隊湧入的數千筆真實市場事件完全消失，報表上的 P99.9 被嚴重美化（即 Gil Tene 所指出的 **Coordinated Omission** 效應）。
- **LLTS 強制規定**：壓測產生器必須採 **開迴路（Open-Loop）固定速率或真實歷史時間間隔排程**；每一筆事件的起算時戳皆是其**預定發送時間（Scheduled Time）**而非實際發送時間，確保任何排隊積壓都真實反映在 HDR Histogram 尾延遲中。

### 3. Sparse Burst 冷快取壓測 + `dry_run` Cache Warming
- **滿載連續跑（Hot Cache）並不能代表真實盤中**：真實市場經常在連續數十毫秒無異動後，於 100 微秒內瞬間湧入一整波掃單大行情。此時 CPU 的 L1i 指令快取、L1d/L2 資料快取與分支預測器（BPU）都已經「變冷（Cold Cache）」，第一筆最關鍵的交易訊號往往承受比滿載平均延遲高 5–10 倍的冷啟動懲罰！
- **壓測標準**：Phase 4 起必須納入 **Sparse Burst 模式**（例如每 50 ms 靜默穿插一次 20 筆突發封包，單獨統計首筆觸發之 P99.9），並實作 **`dry_run` Cache Warming**（背景每隔數十微秒以 `dry_run = true` 旗標讓熱路徑空跑完整解碼→查簿→風控路徑但於最後出口不送單，維持指令與資料長駐 L1/L2 快取）。

### 4. 單變量 A/B 統計晉級門檻（Astra 優化紀律）
每引入一項增加程式碼複雜度的底層微調（例如 SIMD 解析、prefetch、客製化雜湊、Kernel Bypass 切換），必須執行**單變量 A/B 測試**（至少 5 輪獨立執行、記錄完整硬體/頻率/負載環境參數），且滿足以下任一硬門檻才允許合入主線：
- **最差輪的 P99.9 尾延遲改善 ≥ 20%**；或
- **在相同尾延遲上限下，系統可承受之開迴路吞吐容量提升 ≥ 30%**。

未達門檻的過度複雜化一律退回，以維護程式碼清晰度與正確性。

---

## 二、Day-1 黃金撤單競態歷程（Golden Race-Condition Scenario）

許多交易系統直到實盤上線才在「撤單進行中卻剛好成交」的競態條件中帳本爆炸。LLTS 從 Phase 0 起建立這套 **Day-1 黃金測試歷程**，作為單程序 OMS、崩潰復原與對帳的核心不變量基準：

- **已直接執行此 7 步歷程的測試**：Phase 0 單核執行與確定性重播（`tests/test_golden_and_determinism.cpp`）、Phase 2 跨 8/8 崩潰邊界與三方對帳（`tests/test_crash_recovery_reconcile.cpp`）。
- **其他階段的驗證分工**：Phase 3 的 HA Failover（`ha_failover_harness`）與多程序節點混沌演練各自驗證 Fencing 與撤單／殘單隔離不變量；Phase 5 的 Verilator RTL 不含軟體 OMS，改由額度硬分割與 `BANK_COMMIT` 序號視窗（`test_phase5_quota_protocol`、`test_phase5_rtl_cosim`）驗證軟硬體 0 雙花與 0 超額（BLD-04）。

```mermaid
sequenceDiagram
    participant STRAT as "Strategy / Core"
    participant OMS as "OMS & Risk Ledger"
    participant EX as "Exchange Simulator"

    STRAT->>OMS: "1. NewOrder Buy 10 @ 10000 (ClOrdID=1)"
    Note over OMS: "State=PendingNew | Pos=0 | PendingBuy=10 | Exposure=10"
    OMS->>EX: "Send New(10)"
    EX-->>OMS: "2. NewAck (leaves=10)"
    Note over OMS: "State=Open | Pos=0 | PendingBuy=10"
    EX-->>OMS: "3. PartialFill (last=4, leaves=6, exec_id=E1)"
    Note over OMS: "State=PartiallyFilled | Pos=+4 | PendingBuy=6 | Exposure=10"
    STRAT->>OMS: "4. CancelOrder (ClOrdID=1)"
    Note over OMS: "State=PendingCancel | Pos=+4 | PendingBuy=6 (嚴禁提前釋放!)"
    OMS->>EX: "Send Cancel"
    EX-->>OMS: "5. 競態 PartialFill (last=2, leaves=4, exec_id=E2)"
    Note over OMS: "State=PendingCancel | Pos=+6 | PendingBuy=4 | Exposure=10"
    EX-->>OMS: "6. Duplicate PartialFill 重送 (exec_id=E2)"
    Note over OMS: "冪等去重忽略! Pos 維持 +6 | PendingBuy 維持 4"
    EX-->>OMS: "7. Canceled (canceled_qty=4, leaves=0)"
    Note over OMS: "State=Canceled(終態) | Pos=+6 | PendingBuy=0 | Exposure=6"
```

### 黃金歷程強制驗證之四大終態不變量

無論在上述第 1 步至第 7 步的**任何時間點注入 `SIGKILL` 崩潰重啟、網路重複發包或 HA 主備切換**，系統恢復後的最終帳本必須 100% 滿足以下四項不變量：
1. **最終持倉（Final Position）**：嚴格等於 **`+6`**（絕不可因 `E2` 重送變成 `+8`，也絕不可因遺失競態成交變成 `+4`）。
2. **最終在途買單額度（PendingBuy）**：嚴格等於 **`0`**（已撤銷之 4 股於收到 `Canceled` 後精準歸零，無額度洩漏）。
3. **全程最高曝險峰值（Peak Worst-Case Exposure）**：全程每一步皆嚴格 `≤ 10`，且在步驟 4（`PendingCancel`）期間絕不曾虛假降至 `4`。
4. **全生命週期真實發送至交易所之新單總數**：嚴格等於 **`1`**（任何逾時或重啟均不得觸發重複發單）。

---

## 三、Phase 0 – Phase 6 漸進式實作路線與量化驗收門檻

> 每一個階段完成時，都必須產出並歸檔**三份客觀證據**：① 可重現之輸入/輸出雜湊；② 故障注入與不變量測試報告；③ 附完整環境參數的 HDR 統計量測報表（集中索引於 [各階段實測報告與學習紀錄](/roadmap/reports)）。

| 階段 | 狀態 | 核心實作範圍 | 關鍵學習主題 | 量化驗收與晉級門檻 | 實測報告 |
| :--- | :--- | :--- | :--- | :--- | :--- |
| **Phase 0**<br>地基、計時與黃金歷程<br>*(2–3 週)* | **已完成 ✅** | CMake/Ninja/ASan/TSan 骨架、`TscClock`（`cntvct_el0`/`rdtsc` 無除法校準）、`SpscRing`/`SpmcRing`（128B 對齊 + 16KB Magic Ring）、`SlabObjectPool`、HDR Histogram、非阻塞二進位 Logger、單源 YAML 產生器、單核最小撮合器與 **Day-1 黃金撤單競態歷程**。 | Cache Hierarchy、MESI、128B False Sharing、C++ Memory Model（ARM64 弱序 vs x86 TSO）、無配置紀律。 | • 快路徑 `operator new` 計數 = **0** ✅<br>• 跨核 SPSC (64B) **P50 = 41 ns (< 50 ns)**、吞吐 **31.56 M/s** ✅<br>• 黃金歷程 8/8 崩潰邊界復原 + 100 萬事件重跑 10 次 100% 一致 ✅。 | [Phase 0 實測報告](/roadmap/phase-0) |
| **Phase 1**<br>最小閉環 MVP 與確定性重播<br>*(3–5 週)* | **已完成 ✅** | 高擬真 FIFO `ExchangeSimulator`（Limit/Market/IOC/FOK/Post-Only/Replace/STP）、MoldUDP64/ITCH & SoupBinTCP/OUCH 零拷貝編解碼與預組裝樣板、`O(1)` 兩層位元圖 `L3OrderBook`（對照 `std::map` 差分驗證）、64-bit `ClientOrderId`、11×7 表驅動亂序容錯 OMS、庫存偏置做市策略 MVP、`InMemoryWire` + `PosixLoopback`（UDP+TCP）雙傳輸層與 Binary Event Journal `DeterministicReplayRunner`。 | 定點整數價格、開放定址無墓碑雜湊 + `SlabObjectPool` 侵入式鏈表 + 階層 Bitmap 價梯、表驅動亂序 OMS、Event Sourcing 確定性設計。 | • 1,000 萬筆事件與 `std::map` **100% 一致** ✅<br>• `L3OrderBook` **平均 `14.37 ns` (`69.61 M/s`, `2.49×`), `P50 = 41 ns`** ✅<br>• 內部 `Lapp` Tick-to-Trade **`P50 = 83 ns`, `P99.9 = 125 ns`, `alloc = 0`** ✅<br>• Live==Replay + 1,000 萬事件 × 10 次 **SHA-256 100% 一致**；**120 萬組 Codec Fuzz 0 崩潰** ✅。 | [Phase 1 實測報告](/roadmap/phase-1) |
| **Phase 2**<br>風控、控制面與崩潰對帳<br>*(4–5 週)* | **已完成 ✅** | 7 項同步 `InlinePreTradeRisk`（`alignas(128)` 直接索引、`__int128` 防溢位、最壞在途曝險含非原子改單）、盤中 PnL/回撤/OTR 監控、多層 Kill Switch（開機預設 `LOCKED_STARTUP`、L1→L2→L3 + COD）、`ControlPlane`（SPSC + `cmd_id` 冪等 + 版本檢核 + `ControlApplied` 稽核）與 `RcuParamStore` 無鎖熱調參、`mmap` 分段 Journal（`AsyncMmap` vs `StrictWal`、尾筆 vs 中段損壞分流）、原子 Snapshot、行情 Snapshot+Incremental 補包與三方 `Reconciler`。 | RCU / QSBR 無鎖熱更新、最壞在途曝險計算、冪等性、Cancel-on-Disconnect、崩潰一致性與孤兒單/幽靈單三方對帳、計時器解析度對尾延遲比較的影響。 | • Inline 7 項風控 **平均 6.13 ns、批次 P99.9 7 ns（< 25–50 ns）** ✅<br>• 1,000 cmd/s 調參洪流：平均 **+0.27%**、單筆 P99.9 **+0%**（16 tick 批次視角 P99.9 +4.5–14%，詳見報告）✅<br>• 1,000 次跨 6 關鍵點 `kill -9`：**0 重複新單、0 部位/額度錯帳** ✅<br>• 1 萬筆未結單 + 100 萬事件 Warm Restart **59.5 ms** ✅ | [Phase 2 實測報告](/roadmap/phase-2) |
| **Phase 3**<br>多源、多策略、多閘道與 HA<br>*(4–6 週)* | **已完成 ✅**<br>*(HA 已整合進節點，組 C 決議 5)* | `llts-supervisor` + 10 個工作程序（7 類角色 + 測試輔助 `exchange-sim`；Stage 0–5 啟動閘門 + SHM `heartbeat_tsc` 看門狗 + `producer_epoch` + worker 獨立偵測 supervisor 死亡自鎖）、A/B 雙線無分支仲裁（同序異文隔離）、多策略隔離與 `MultiStrategyCore`（已內嵌 Tier 1 `InlinePreTradeRisk` 與 `UNKNOWN` 狀態）、跨策略 STP、FIX 4.4 + OUCH 雙交易所路由（`SmartOrderRouter` 跨市場選路，非同交易所多連線 striping）、Primary/Standby HA + Fencing（`ha_failover_harness` 100 次切換驗證；組 C 決議 5 已整合進 `llts_node`：熱備 core、fencing epoch、journald 複寫與 core 快照）。 | Multicast A/B 仲裁、SPMC 慢消費者保護、64-bit `ClientOrderId`、FIX Session 語意、跨市 Legging Risk、HA Fencing 防腦裂。 | • 單線 1% 丟包 A/B 仲裁後 **零缺口**（121,726 訊息）✅<br>• 100 次 Failover（50 SIGKILL + 50 SIGSTOP，於獨立 harness）**0 重複委託、0 遺失、0 雙主**，閘道擋下 21,603 筆殭屍委託 ✅<br>• 殺死 1 策略：只批撤該策略、他策略持續成交 ✅（Phase 4 補量：他策略 P99 `+0.6% / −1.2%`）<br>• 50 萬筆/s 開迴路 10 分鐘 **0 未解釋遺失**、1,000 次急停 **P99 64.5 µs**（Phase 4 補量）✅ | [Phase 3 實測報告](/roadmap/phase-3) |
| **Phase 4**<br>OS 調優與 Kernel Bypass<br>*(4–6 週)* | **已完成 ✅**<br>*(macOS 範圍；Linux 專屬項 ⏳)* | **macOS 實際完成**：開迴路壓測 + Coordinated Omission 修正、**Sparse Burst 冷快取壓測 + `dry_run` Cache Warming**、Astra 單變量 A/B 框架、零拷貝傳輸契約（C1–C6）與 `AF_XDP` / DPDK / `ef_vi` Mock Adapter 一致性測試。<br>**規劃中 / Linux 專屬（⏳ 未實作）**：`SystemHealthChecker` ⏳、Linux `isolcpus`/`perf`/`perf c2c`/`osnoise` ⏳、LTO/PGO ⏳、Linux 實體機真實 `AF_XDP` / DPDK / `ef_vi` 與 `Lwire` ⏳。 | `isolcpus`/`nohz_full`/C-states/NUMA/HugePages、NIC DMA 與 RSS、冷快取尾延遲效應、開迴路壓測與硬體時戳 `SO_TIMESTAMPING`/PTP。 | • Sparse Burst 下 **P99.9 / P50 收斂至 < 2.5–3×**<br>• 每項微調皆過 Astra A/B 晉級門檻（最差輪 P99.9 降 **≥ 20%** 或容量增 **≥ 30%**）<br>• Linux 實機 `AF_XDP` 較標準 Socket 降 **60%+** 網路延遲（配 `ef_vi` 挑戰 **< 2 µs** wire-to-wire）。<br>**M3 實測**：開迴路壓測 + CO 修正 ✅；`dry_run` 首筆 P99 `11.1 → 2.0 µs`，比值 `11.8×` 未達 ⚠️；4 項微調 **0/4 過門檻、全部回退** 📏；零拷貝契約 + ef_vi/DPDK/AF_XDP mock 一致 ✅；Linux `Lwire` 與 `SystemHealthChecker` 未做 ⏳ | [Phase 4 實測報告](/roadmap/phase-4) |
| **Phase 5**<br>軟硬體協同（HAL & Verilator RTL）<br>*(5–8 週)* | **已完成 ✅**<br>*(Verilator 模擬範圍；節點以 HalDeviceModel 接入)* | HAL 4 通道契約（128 B BAR0）、Rule Compiler（靜態風控校驗 + CPU/FPGA 額度硬分割與四步收回 + `one_shot` 自鎖 + 單調 `BANK_COMMIT` 雙水位防無關封包重送）、`SwEmulatedHal` → `ShmDevice` → 4 模組 SystemVerilog RTL（`axi_eth_rx_parser` / `hw_trigger_cam` / `hw_inline_risk_gate` / `tx_template_patcher`）+ **Verilator 週期精確聯合模擬**（看門狗 `tick` 與緊急 `ARM_KILL`/`HEARTBEAT` 獨立於 `op_ready`，連續流量下 0 週期延遲）。註：HAL 目前為獨立驗證平台，是否接入 `llts_node` 待組 C 拍板。 | 硬體 Cut-Through 管線、AXI4-Stream、MMIO Double-Bank 切換、PCIe DMA Ring、額度防雙花協定、5ms 硬體看門狗。 | • 100 萬封包向量 RTL 與軟體參考模型 **0 差異**<br>• Verilator 模擬（250–322.26 MHz 假設）規則觸發核心 **< 35–64 cycles（~110–256 ns）**<br>• 10 萬次軟硬體交叉壓測 **0 超額、0 腦裂**；連續 100% 線速流量下看門狗與緊急 Kill **0 週期延遲**鎖門。<br>**M3 實測**：1M 封包 RTL = golden = SwMock = Shm **SHA-256 0 差異** ✅；首 byte 進 → 首 byte 出 **18 cycles**（@322.26 MHz 假設 `55.9 ns`）✅；10 萬步交叉壓測 **0 超額、0 雙花** ✅；連續 RX 看門狗／緊急 Kill（C01）與無關封包換 bank（C02）回歸全過 ✅ | [Phase 5 實測報告](/roadmap/phase-5) |
| **Phase 6**<br>微結構回測、混沌工程與延伸<br>*(3–4 週)* | **已完成 ✅** | 確定性微結構回測器（驅動單程序 `TradingPipeline`，含自身延遲模型、Queue Position 排隊消耗模型、Markout Curve / Adverse Selection 分析）、21 劇本 `ChaosTestSuite`（S01–S15 執行於 in-process `ChaosNode`，S16–S21 執行於真實多程序 `llts_node`；組 C 決策 8 另將 S04/S05/S10/S14 移植至 `llts_node`，共 25 個）；選配接真實 Crypto Testnet（Shadow Mode）或上實體 FPGA 板卡（Corundum / Alveo）⏳。 | 微結構逆向選擇成本、延遲敏感度曲線、混沌故障不變量驗證；延伸至期權 Greeks 或跨機 Aeron 複寫。 | • 單核歷史 L3 重播吞吐 **> 500 萬 events/s**<br>• 21 個混沌故障劇本 **100% 自動通過**，零死鎖、零風控穿透。<br>**M3 實測**：零延遲全可見回測 = Phase 1 閉環（SHA-256 相同）✅；佇列回測 **6.12 M events/s** ✅；markout 58 ns/fill 📏；**21/21 混沌情境**自動通過 ✅；選配的 Crypto Testnet / 實體 FPGA 未做 ⏳ | [Phase 6 實測報告](/roadmap/phase-6)<br>[全專案總結](/roadmap/summary) |

---

## 四、開工必讀 10 大避坑指南

在寫下第一行核心程式碼之前，務必將這十條高昂實盤教訓銘記在心：

1. **不要只看平均延遲，也不要只跑滿載壓測**：市場安靜數十毫秒後的突發冷快取首筆延遲（Sparse Burst）與開迴路下的 P99.9 / Max 才是生死線。
2. **禁止在快路徑偷藏 `malloc`、syscall 或 C++ 例外**：測試期覆寫全域 `operator new`，進入 `armed` 狀態後任何動態配置一律直接 `abort()`，絕不姑息。
3. **無鎖 Ring 必防 False Sharing 與 ARM64 弱記憶體序陷阱**：游標必須 `alignas(128)` 隔離並快取對端索引；在 Apple Silicon + TSan 下實測能提早抓出 x86 TSO 掩蓋的 Acquire/Release 缺陷。
4. **價格嚴禁使用 `double` / `float`**：全面採用 `int64_t` 定點 ticks，所有 `price * qty` 名目乘法提升至 `__int128` 防止溢位穿透風控。
5. **不可把「送出撤單」當成「已撤單」**：`PendingCancel` 期間仍可能收到成交回報，未收到確定的終態前絕不可提前釋放風控額度。
6. **不可把「斷線 / 逾時」當成「拒單」**：貿然往另一閘道重送會直接釀成雙重下單；必標為 `Unknown`、鎖住額度並走三方對帳查證。
7. **不同市場的序號不可混用去重**：唯有同一邏輯頻道的 A/B 冗餘線才共用序號；行情 Snapshot 與增量的接合點錯誤會引發比崩潰更可怕的「靜默錯簿」。
8. **CPU 與 FPGA 絕不可共享同一份非同步額度各自放行**：必採硬分割預扣、`one_shot = 1` 自鎖與 5ms 硬體看門狗；調回額度嚴格執行「凍結 → 排清 → 對帳 → 收回」。
9. **HA 的雙主腦裂（Split-Brain）比短暫停機致命百倍**：無法透過外部 Fencing 證明舊主已完全隔離前，備機嚴禁送出任何一筆新單。
10. **先做對、能重播、有尺規，再做極致最佳化**：過早引入 DPDK 或 FPGA 會將邏輯 Bug 與底層硬體除錯攪成一團，使你完全失去因果歸因能力。

---

## 五、推薦學習書單、經典演講與協定規格資源

### 系統效能、微架構與無鎖併發
- **Ulrich Drepper** — *What Every Programmer Should Know About Memory*（深入理解 CPU Cache Hierarchy、TLB、Prefetching 與 NUMA 的聖經級必讀文章）
- **Anthony Williams** — *C++ Concurrency in Action (2nd Ed.)*（精準掌握 C++ Memory Model、Acquire-Release 同步與無鎖資料結構）
- **Brendan Gregg** — *Systems Performance (2nd Ed.)*（Linux `perf`、火焰圖、排程延遲與系統瓶頸剖析方法論）
- **Carl Cook (CppCon 2017)** — *When a Microsecond Is an Eternity: High Performance Trading Systems in C++*（低延遲 C++ 實戰慣例與冷快取效應經典演講）
- **David Gross (CppCon 2024)** — *Low-Latency C++* & **Gil Tene** — *How NOT to Measure Latency*（深入解構 Coordinated Omission 與 HDR Histogram）

### 交易所協定與市場微結構
- **NASDAQ TotalView-ITCH 5.0 & OUCH 5.0 Protocol Specifications**（最經典的精簡固定長度二進位 L3 行情與極速下單協定範本）
- **CME Group SBE (Simple Binary Encoding) & MDP 3.0**（現代零拷貝二進位編解碼與 A/B 雙線 Multicast 仲裁標準參考）
- **FIX Trading Community — FIX 4.4 / FIXT 1.1 Session Protocol**（理解 Sequence Reset、Gap Fill、PossDupFlag 與斷線重連語意）
- **SEC Rule 15c3-5 (Market Access Rule) & MiFID II RTS 6 / RTS 25**（機構級 Pre-trade 風控閘門、Kill Switch 與時鐘同步合規框架）

### 軟硬體協同與 SystemVerilog / Verilator
- **Verilator Official Documentation**（C++ 週期精確聯合模擬與 FST/VCD 波形除錯）
- **Corundum Open-Source FPGA NIC**（參考開源 10G/25G/100G FPGA 網卡之 PCIe DMA 與 AXI4-Stream 架構）
- **Solarflare / AMD `ef_vi` & Linux `AF_XDP` Documentation**（理解零拷貝網卡 Ring Descriptor 與 Kernel Bypass 原理）
