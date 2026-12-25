# 全專案總結：Phase 0–6 架構、M3 實測與未完成事項

<div class="llts-badge-row">
  <span class="llts-badge">Phase 0–6 全部完成 ✅</span>
  <span class="llts-badge">Apple M3 單機驗證</span>
  <span class="llts-badge">Debug(ASan+UBSan) / TSan / Release 全綠、0 warning</span>
  <span class="llts-badge">25 個混沌情境自動通過</span>
</div>

這一頁把七個階段收成一張圖：系統長什麼樣子、每一階段在 Apple M3 上量到什麼、還有哪些事情**沒有做或做不到**，以及換到 Linux 實體機與真實硬體時應該先做什麼。每個數字的細節與量測條件都在對應的階段報告裡。

---

## 一、架構總覽

```mermaid
flowchart LR
    subgraph VENUE["交易所 / 模擬器（Phase 1）"]
        EX["ExchangeSimulator<br/>FIFO 撮合、STP、COD、drop copy"]
    end
    subgraph MD["行情（Phase 1–3）"]
        AB["A/B 仲裁<br/>AbFeedArbiter"]
        GR["Snapshot + Incremental<br/>GapRecoveryManager"]
        BOOK["O(1) L3OrderBook"]
    end
    subgraph CORE["核心（Phase 1–2）"]
        STRAT["策略<br/>MM / Taker"]
        OMS["11×7 表驅動 OMS<br/>最壞在途曝險"]
        RISK["7 項同步前置風控<br/>Kill Switch / 看門狗"]
    end
    subgraph EGRESS["出口（Phase 1/3/4）"]
        OUCH["OUCH 樣板 / FIX 4.4<br/>SOR、零拷貝傳輸契約"]
    end
    subgraph HW["硬體快路徑（Phase 5）"]
        RTL["HAL 四通道 + RTL<br/>Parser → CAM → Risk Gate → TX Patcher"]
    end
    subgraph OPS["韌性與驗證（Phase 2/3/6）"]
        JRN["mmap Journal / Snapshot<br/>三方對帳"]
        SUP["Supervisor Stage 0–5<br/>熱備 core + HA fencing"]
        BT["微結構回測 + Markout<br/>混沌套件 21 情境"]
    end
    EX -- "MoldUDP64/ITCH A+B" --> AB --> GR --> BOOK --> STRAT --> OMS --> RISK --> OUCH -- "SoupBinTCP/OUCH" --> EX
    EX -- "Exec reports" --> OMS
    EX -. "ITCH" .-> RTL -. "OUCH (cut-through)" .-> EX
    OMS -.-> JRN
    SUP -.-> CORE
    BT -.-> CORE
```

| 層 | 主要元件 | 設計重點 |
| :--- | :--- | :--- |
| 地基（Phase 0） | `HardwareClock`（`cntvct_el0`）、128 B 對齊 SPSC/SPMC、16 KB Magic Ring、Slab pool、YAML → C++/Python/SV 單一來源 schema | 快路徑 0 配置；ARM64 弱序 + TSan 提早抓記憶體序錯誤 |
| 交易閉環（Phase 1） | ITCH/OUCH/SoupBinTCP 零拷貝編解碼、O(1) L3 簿、FIFO 交易所模擬器、表驅動 OMS、做市 MVP | 時鐘與傳輸層依賴注入 → 單程序 `TradingPipeline` 在 Live / Replay / Backtest 共用同一份程式碼（組 C 後單程序與多程序 `llts_node` 共用同一個 `core::TradingCore`） |
| 風控與耐久（Phase 2） | 7 項同步風控、多層 Kill Switch、RCU 熱調參、mmap Journal（`AsyncMmap` / `StrictWal`）、三方對帳 | 預設 `trading_armed = false`、無硬編碼解鎖 token；未收到終態前不釋放額度；斷線 / 逾時 = `UNKNOWN`，不猜測重送 |
| 多程序與 HA（Phase 3） | `llts_node` supervisor + 11 個工作程序（含熱備 core）、SHM 匯流排（`producer_epoch`）、A/B 仲裁、多策略、FIX 4.4 + OUCH 雙市場 SOR、節點內熱備 core（fencing epoch、journald 複寫、core 快照） | 逐角色崩潰隔離、獨立 sticky OOB Kill Gate、策略唯讀 `NodeControl`、worker 偵測 supervisor 死亡自鎖；HA fencing 100 次切換 0 雙主（harness）；節點內主 core `SIGKILL` / `SIGSTOP` 後熱備約 500 ms 取得新 epoch 接手、重播一致（組 C 決議 5） |
| OS 與傳輸（Phase 4） | 開迴路壓測（CO 修正）、Sparse Burst + `dry_run`、單變量 A/B、零拷貝傳輸契約 + ef_vi/DPDK/AF_XDP mock | 先有尺規再最佳化；不過門檻就回退；Linux `SystemHealthChecker` / `Lwire` 尚未實作 |
| 軟硬體協同（Phase 5） | HAL 四通道（128 B BAR0）、Rule Compiler、額度防雙花協定（雙單調水位）、SwMock / ShmDevice / Verilator RTL | 三個後端與軟體黃金參考逐位元相同；RTL 看門狗與緊急 Kill 獨立於 `op_ready`；HAL 已接入 `llts_node`（core 額度/心跳、稽核入 WAL、supervisor 管理 hw-sim，RTL 選配） |
| 回測與混沌（Phase 6） | 佇列位置回測、延遲模型、markout、21 + 4（節點移植）個混沌情境、一鍵回歸 | 回測與 S01–S15 執行於單程序 `TradingPipeline` / `ChaosNode`；S16–S21 與 S04N/S05N/S10N/S14N 執行於真實多程序 `llts_node`（BLD-01，組 C 決策 8） |

---

## 二、各階段 Apple M3 關鍵數據

| 階段 | 關鍵數據（Release, Apple M3） | 報告 |
| :--- | :--- | :--- |
| Phase 0 | 跨核 64 B SPSC **P50 41 ns**、31.56 M/s；Magic Ring 256 B 88.58 M/s；`now_ns()` 0.81 ns；熱路徑 `operator new` = 0 | [Phase 0](/roadmap/phase-0) |
| Phase 1 | L3 簿 **14.37 ns/op**（較 `std::map` 快 2.49×）；內部 Tick-to-Trade **P50 83 ns / P99.9 125 ns**、0 配置；1,000 萬事件 × 10 次 SHA-256 相同；POSIX loopback RTT P50 22.5 µs | [Phase 1](/roadmap/phase-1) |
| Phase 2 | 7 項風控 **6.13 ns**；1,000 萬筆對抗 fuzz 穿透 0；`AsyncMmap` 47.6 ns vs `StrictWal` P50 17.5 µs；1,000 次 `kill -9` 0 重複新單；Warm Restart 59.5 ms | [Phase 2](/roadmap/phase-2) |
| Phase 3 | 單線 1% 丟包 A/B **零缺口**；SHM 半寫可見 0；kill -9 重啟 2.5–10 ms；100 次 failover 0 雙主；節點 T2T 預設 P50 ~44 µs、`--spin` P50 2.1–2.5 µs | [Phase 3](/roadmap/phase-3) |
| Phase 4 | 50.9 萬筆/s 開迴路 10 分鐘 **0 未解釋遺失**（P50 1.0 µs / P99 29.6 µs）；1,000 次急停 P99 64.5 µs；4 項微調 0/4 過門檻（全部回退）；6 個傳輸後端 SHA 相同 | [Phase 4](/roadmap/phase-4) |
| Phase 5 | 1M 封包 golden = SwMock = Shm = **Verilator RTL**；首 byte 進 → 首 byte 出 **18 cycles**（@322.26 MHz 假設 55.9 ns）；10 萬步交叉壓測 0 超額 0 雙花；看門狗恰於 5 ms 鎖門 | [Phase 5](/roadmap/phase-5) |
| Phase 6 | 零延遲全可見回測 = Phase 1 閉環（SHA 相同）；佇列回測 **6.12 M events/s**；markout 58 ns/fill；延遲 ≥ 100 µs 使做市 markout 轉負；21 個混沌情境 21/21（Release 2.6 s） | [Phase 6](/roadmap/phase-6) |

**測試規模**：71 個 CTest 目標（含 RTL 共模擬與 lint、跨執行緒閘道回報測試、核心 WAL 反壓與混合重播測試、多程序安全測試 `test_node_safety`、schema codegen 檢查 `test_schema_codegen_check` 與混沌套件；未裝 Verilator 時為 69 個），Debug(ASan+UBSan)、TSan（`halt_on_error=1`）、Release 三種建置全綠，乾淨建置 0 warning；一鍵回歸：`scripts/regression.sh`；GitHub Actions CI（`.github/workflows/ci.yml`）於每次 push/PR 自動執行 schema 檢查與文件建置；macOS 三組 CTest（不含 Verilator）改為手動觸發。

---

## 三、已知限制與未完成事項（彙整自各階段報告）

[Phase 6 後續修正](/roadmap/phase-6) 已完成兩項重驗。OMS 在 `PENDING_REPLACE` 或 `PENDING_CANCEL` 時保留第一筆異動與預留額度，並將亂序成交歸回替換鏈。400 µs 委託延遲測例中，指向已替換 ID 的拒單由 32,641 降至 0。Phase 4 演練改為等待兩個出口確認 ARMED 與行情帳本閉合，TSan 八路平行重跑 240/240 通過，9,600 次急停零逾時。回歸預設恢復平行執行。黃金雜湊與前後事件數見 Phase 6 驗證結果。

| 類別 | 限制 | 出處 |
| :--- | :--- | :--- |
| 架構 | **單一交易核心（ARC-01 / ARC-02，組 C 決議 1 已收斂）**：`TradingPipeline` 由節點自身階段（feed → 策略宿主 → `TradingCore` → 出口）以 `FifoChannel` 組成；剩餘差異只在階段通道（程序內 FIFO vs SHM ring）。core 拒單對策略改為非同步回報、`kOmsKeySoA` 不再有作用 | 組 C |
| 對帳 | **三方對帳已接入節點（GW-01，組 C 決議 3）**：`ord-gw` 以帶出站串流位置的 Open Orders 查詢與 core 帳本、閘道視圖三方比對，交易所 drop copy 經 `dc<v>` ring 直接進 core（`exec_id` 去重，只通知策略一次）。限制：查詢是 exchange-sim 的帶外 SHM API（不是 FIX `35=AF`）；drop copy 是 SHM ring，不是獨立 FIX drop-copy session | 組 C |
| 平台 | **macOS 無法綁核 / 隔離核心**（Apple Silicon 忽略 affinity tag），沒有 `isolcpus` / `nohz_full` / C-states / NUMA / HugePages；`--spin` 模式尾延遲受排程影響（急停 P99 1.53 ms、殺策略他策略 P99 +84%） | Phase 3、4 |
| 平台 | `SystemHealthChecker`、`perf` / `perf c2c` / `osnoise`、LTO/PGO **未做** | Phase 4 |
| 量測 | 所有延遲都是軟體時戳的 `Lapp`；沒有 NIC 硬體時戳、沒有 `Lwire`；M3 計數器 41.67 ns 量化使 < 100 ns 的分位數只能批次計時 | Phase 0–6 |
| 量測 | Sparse Burst P99.9/P50 < 2.5–3× **未達成**（最佳 11.8×，持續熱參考也是 12.9×） | Phase 4 |
| 測試 | **混沌套件受測組裝分工（BLD-01）**：S01–S15 執行於 in-process `ChaosNode`（`TradingPipeline` + `InlinePreTradeRisk` + `StrictWal`），S16–S21 執行於真實多程序 `llts_node`；組 C 決策 8 另將 S04/S05/S10/S14 移植為 S04N/S05N/S10N/S14N 對真實 `llts_node` 執行（S04 的舊序號重新登入未移植：節點 OUCH session 無序號，FIX 序號接續見 S18）。此外 S15 要求快讀者全數收齊訊息，CTest 保留 `RUN_SERIAL`。 | Phase 6 |
| 網路 | **Kernel bypass 只有 mock 後端**（ef_vi / DPDK / AF_XDP 只實作契約與一致性測試）；`AF_XDP` 降 60%、`ef_vi` < 2 µs wire-to-wire 未驗證 | Phase 4 |
| 網路 | 行情 A/B 是兩條 SHM 位元組管道、ord-gw 與交易所之間是 SHM pipe，不是真正的 UDP Multicast / TCP；**SBE 尚未實作**，COD 僅為模擬交易所選項（GW-05）；HA 主備在同一台主機、共用 SHM，STONITH 為同主機 `SIGKILL`、複寫為 SHM ring，沒有跨機 fencing 與網路複寫（SUP-04） | Phase 3 |
| 耐久 | **`StrictWal` 不保證斷電耐久**：macOS `msync(MS_SYNC)`/`fsync` 只交給磁碟控制器，需 `F_FULLFSYNC`（毫秒級）；`kill -9` 模型（OS 存活）下不遺失 | Phase 2 |
| 耐久 | 磁碟滿以 `RLIMIT_FSIZE` 模擬，未測真實檔案系統滿載 / EIO | Phase 6 |
| 控制 / 觀測 | **最小控制面與遙測（組 C 決策 7）**：本地 CLI `llts_node ctl`（status / stats / arm / disarm / kill / restore / reconcile / estop / oob-kill / oob-reset / stop）經 `llts-ctrl` 簽署後送入 core 並回報結果，操作員 DISARM 會擋下自動重新武裝；`llts-telemetryd` 讀取行情延遲與 T2T 統計並發布快照。**Prometheus 匯出、T0–T5 `TraceSpan`／Probe Ring、RBAC 與 gRPC 遠端介面延後至 Linux 階段**；存取控制僅靠 SHM 檔案權限 | Linux 階段 |
| 協定 | FIX Session 只實作本系統需要的子集（無加密、Reject / Logout 邊界情況不完整） | Phase 3 |
| 硬體 | **RTL 未合成、未做時序收斂**，250 / 322.26 MHz 是假設；TX 假設 MAC 永遠 ready；cut-through 觸發前不檢查 FCS；一包最多一單；沒有實體 FPGA；節點內硬體快路徑僅支援單一一次性規則，且與軟體單共用模擬 venue 0 OUCH 會話 | Phase 5 |
| 硬體 / CI | 合併前必須在本機以 PR 的最終 commit 跑完整 `scripts/regression.sh`（含 RTL lint 與共模擬，需安裝 Verilator）。GitHub Actions CI（`.github/workflows/ci.yml`）只在每次 push / PR 跑 schema `--check` 與文件建置；macOS Debug/TSan/Release 的非 RTL CTest 改為手動觸發，且**不跑 Verilator** | Phase 5 / BLD-02 |
| 回測 | 行情為合成資料；佇列回測沒有市場衝擊；交易所內部處理時間假設為 0；延遲分佈來自 M3 `Lapp` | Phase 6 |
| 時鐘 | 時鐘跳動只靠牆鐘 vs 單調鐘偵測，沒有 PTP / 交易所時戳交叉檢查 | Phase 6 |

---

## 四、建議的下一步（Linux / 真實硬體）

依投入產出排序：

1. **Linux x86-64 實體機基準線**：`isolcpus` + `nohz_full` + `rcu_nocbs` 隔離 2–4 顆核心、關 C-states / turbo 固定頻率、HugePages、IRQ 親和性；補齊並啟用 `SystemHealthChecker`（尚未實作）在啟動時驗證這些條件，不滿足就拒絕 ARM。先重跑 Phase 3/4 的 `--spin` 尾延遲與急停 P99，這是 macOS 上唯一明顯未達標的一組數字。
2. **硬體時戳與 `Lwire`**：網卡 `SO_TIMESTAMPING`（RX/TX 硬體時戳）+ PTP；或光纖分接 tap。把 `TimestampSource` 契約接上真實來源，讓所有報告同時有 `Lapp` 與 `Lwire`。
3. **真實 kernel bypass 後端**：先 `AF_XDP`（zero-copy、`XDP_REDIRECT`），再 `ef_vi`（Solarflare/AMD X2/X3）或 DPDK；同一份傳輸契約（C1–C6）與 Phase 4 一致性測試直接沿用，目標是 SHA-256 與 mock 後端相同。
4. **耐久性**：Linux 上 `O_DIRECT` + `fdatasync` 或 NVMe 帶 PLP 的裝置；對 `StrictWal` 做真實斷電（或 `dm-flakey`）測試；磁碟滿 / EIO 用 `dm-error` 注入，取代 `RLIMIT_FSIZE`。
5. **真實行情回測**：接 NASDAQ ITCH 5.0 歷史檔（或加密貨幣交易所 L3），用 Phase 6 `llts_backtest` 跑佇列與延遲矩陣；用 `ExchangeVenue` 與 `QueueVenue` 的差距估計市場衝擊。延遲分佈改用 Linux 實測 `Lwire`。
6. **FPGA 實板**：Phase 5 RTL 在 Vivado / Quartus 合成並做時序收斂（目標 322.26 MHz），接 Corundum 或 Alveo 的 MAC + PCIe DMA；HAL 契約、Rule Compiler、額度協定與 Verilator 測試向量全部沿用，`VerilatorDevice` 換成 PCIe BAR 的 `HalDevice` 實作。
7. **跨機 HA**：兩台機器、真實網路分割（`tc netem` / 拔線），fencing 改由交易所端 session epoch 或外部仲裁（例如共享儲存上的租約）提供。

---

## 五、一鍵重現

```bash
scripts/regression.sh            # Debug(ASan+UBSan) + TSan + Release：建置、0 warning、全部 CTest、重播比對、混沌、殘留檢查
scripts/chaos/run_chaos.sh       # 只跑 25 個混沌情境並輸出摘要表
./build-release/bench_phase6     # 回測吞吐、markout 成本、混沌套件時間
./build-release/llts_backtest study --steps 1000000 --out-dir /tmp/p6 \
  && python3 tools/markout/markout_report.py --fills /tmp/p6/fills.csv --out-dir /tmp/p6
```

相關文件：[Phase 0–6 路線與量測尺規](/roadmap/phases)｜[各階段實測報告索引](/roadmap/reports)｜[Phase 6 報告](/roadmap/phase-6)
