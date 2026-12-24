# Phase 5 實作規格與 Apple M3 實測學習筆記

<div class="llts-badge-row">
  <span class="llts-badge">狀態：已完成 ✅（Verilator 模擬範圍）</span>
  <span class="llts-badge">Verilator 5.054</span>
  <span class="llts-badge">1M 封包 golden = SwMock = Shm = RTL（SHA-256）</span>
  <span class="llts-badge">RTL 首 byte 進 → 首 byte 出 18 cycles</span>
  <span class="llts-badge">10 萬步交叉壓測 0 超額 0 雙花</span>
</div>

> **實測環境快照**：Apple M3（8 Cores = 4P + 4E, ARM64 / ARMv8.6-A, macOS Darwin 27.0.0）｜計數器實際每 **≈41.67 ns** 才跳一次｜Apple Clang（C++23, `-fno-exceptions -fno-rtti`）｜CMake + Ninja｜Release `-O3 -mcpu=native`｜**Verilator 5.054**（`brew install verilator`）

Phase 5 把 Phase 1 的 OUCH 樣板與 Phase 2 的前置風控「搬到網卡上」：在 CPU 與一張假想 FPGA 網卡之間定一份 **HAL 四通道契約**，用 **Rule Compiler** 把規則編成位元格式，以 **額度防雙花協定** 管理 CPU 與硬體共用的風險額度，再讓三個後端——**SwMock**、跨程序 **ShmDevice**、可合成 **SystemVerilog RTL**（Verilator 週期精確模擬）——實作同一份契約，逐位元比對它們與軟體黃金參考的輸出。

**沒有真的 FPGA、沒有合成與時序收斂**；頻率換算一律標示為「假設」。

---

## 一、新增檔案

| 類別 | 檔案 | 職責 |
| :--- | :--- | :--- |
| Schema 生成 | `schema/canonical_events.yaml`（`hal_constants:`）、`scripts/codegen/gen_schema.py` | HAL 位址、狀態位、阻擋原因位、ingress 位移等常數集中在 YAML。一次生成 `include/llts/hal/hal_constants.hpp` 與 `rtl/llts_pkg.sv`（enum、localparam、packed struct）。`SCHEMA_HASH` 不變（`0x9EE341A8130E9FAB`；組 C 原生 REPLACE 後改為 `0xDD8FB5DC034BDAFD`，見 [Phase 6 黃金雜湊表](/roadmap/phase-6#group-c-golden)）。 |
| HAL 契約 | `include/llts/hal/hal_contract.hpp` | `HalControlRegisters`（128 B）、`HalTriggerRule`（64 B）、`HalOrderTemplate`（256 B）、`HwAuditEvent`（64 B），以及抽象 `HalDevice`（`mmio_write` / `rx_frame` / `tick` / `sync` / `poll`）。 |
| 封包 | `include/llts/hal/hal_frames.hpp` | ingress：Eth/IPv4/UDP/MoldUDP64/ITCH AddOrder，100 B。egress：Eth/IPv4/TCP/SoupBinTCP/OUCH Enter，101 B，取自 Phase 1 `OuchEnterOrderTemplate`。另有全量重算 checksum 的黃金版本，以及和硬體等價的 RFC 1624 增量版本。 |
| 裝置規格 | `include/llts/hal/hal_device_model.hpp` | `HalDeviceModel` 是位元精確規格；`SwMockDevice` 是 Stage A 後端；`HalDriver` 負責 Double-Bank 寫入與翻轉。 |
| Rule Compiler | `include/llts/hal/rule_compiler.hpp` | 文字 DSL → 規則表位元格式，含 validate、compile 與 disassemble。`GoldenInterpreter` 是軟體解譯規則的黃金參考，接上 Phase 1 `ItchDecoder` 與 OUCH 樣板。 |
| SHM 裝置 | `include/llts/hal/shm_device.hpp`、`apps/llts_node.cpp`（`hw-sim`） | `ShmDeviceServer` 跑裝置迴圈；`ShmDevice` 是 host 端，可在同程序 thread 開裝置，也可 spawn `llts_node hw-sim <prefix>` 子程序。完整節點中 `hw-sim` 另由 supervisor 以槽位 11 管理（組 C 決策 6）。 |
| 防雙花 | `include/llts/hal/quota_protocol.hpp` | `HwQuotaCoordinator`：額度硬分割、`one_shot` 自鎖、Freeze → Drain → Reconcile → Reclaim、以 Mold 序號決定訊號歸屬。 |
| RTL | `rtl/axi_eth_rx_parser.sv`、`hw_trigger_cam.sv`、`hw_inline_risk_gate.sv`、`tx_template_patcher.sv`、`llts_hw_top.sv` | 4 模組 + top：MMIO 解碼、看門狗、DMA 稽核輸出。 |
| 模擬 | `rtl/sim/verilator_device.{hpp,cpp}` | `VerilatorDevice` 實作同一個 `HalDevice`，另可做串流、mid-packet MMIO 注入、VCD 與 ASCII 波形。 |
| 測試 | `tests/test_phase5_rule_compiler.cpp`、`test_phase5_hal_equivalence.cpp`、`test_phase5_quota_protocol.cpp`、`test_phase5_rtl_cosim.cpp`、`test_phase5_rtl_lint`（CTest 直接呼叫 `verilator --lint-only -Wall`） | 見第四節。 |
| 基準 | `benchmarks/bench_phase5.cpp`、`bench_phase5_rtl.cpp` | 見第五節。 |

---

## 二、HAL 四通道契約

| 通道 | 位址 / 形式 | 內容 |
| :--- | :--- | :--- |
| ① MMIO 控制暫存器 | `0x0000–0x007F`（128 B） | `ARM_KILL`（0x08）、`BANK_SELECT`（0x10，`(version<<32)\|bank` 一次 64-bit 寫入）、`HEARTBEAT`（0x18）、`QUOTA_EPOCH`（0x20）、`WD_TIMEOUT`（0x48）、`TCP_SEQ`（0x50）、`UDP_PORT`（0x58） |
| ② Double-Bank 規則表 | `0x1000 + bank·0x400 + slot·0x40` | 2 bank × 16 規則 × 64 B：觸發價、比較方向、監看邊、最小量、下單量、價差、額度、已用、`one_shot`、樣板 id、ClOrdID base |
| ③ 訂單樣板 | `0x2000 + id·0x100` | 8 個預建 OUCH 整框（≤ 240 B），含 `TMPL_FLAG_TCP_PATCH` |
| ④ DMA 稽核環 | `HwAuditEvent` 64 B | `RULE_FIRED` / `RISK_BLOCKED` / `BANK_COMMIT` / `WATCHDOG_TRIP` / `KILL_ASSERTED`，`src_id=0x4857`，時間戳取裝置的 tick 時基 |

裝置語意的重點如下：

- **CAM 選規則**：在 SOP 鎖定當時的 bank，取 enabled 且命中的規則中 slot 最小者，一包最多下一單。
- **閘門條件**：`ARMED ∧ ¬KILL ∧ ¬WATCHDOG ∧ consumed+qty ≤ quota ∧ 樣板有效`。
- **下單欄位**：ClOrdID = base + fired_count；價格 = 市價 + offset。
- **`one_shot`**：觸發同一拍清掉 `enabled`。
- **看門狗**：1 µs tick 時基，預設 5000 tick 沒心跳就鎖 TX。鎖定後 sticky，必須 arm 由 0 → 1 重新上膛才解除。

---

## 三、取捨與踩過的坑

### 1. 規格裡的 64 B 控制暫存器其實是 72 B

原規格寫 `static_assert(sizeof(HalControlRegisters) == 64)`，但欄位加總是 72 B，編譯期 assert 直接抓到。改為 128 B BAR，把 config 暫存器移到 0x48 / 0x50 / 0x58，並保留 4 個 qword 給未來使用。**教訓**：記憶體映射結構一定要寫 `static_assert(offsetof(...))`，不能只檢查總大小。

### 2. SV 的 `type` 是保留字

canonical `EventHeader` 有一個欄位叫 `type`，生成 SV packed struct 時直接撞上保留字。現在生成器裡有 `SV_RESERVED` 集合，遇到保留字就自動加底線（`type_`）。另外，packed struct 在 SV 裡以 MSB 優先宣告；要讓 C++ 小端記憶體與 SV 位元向量逐 byte 對齊，生成器必須**反序**輸出欄位。

### 3. 真正的雙花競態：Reclaim 與最後一次 fire 在同一批被 drain

第一版協定在 10 萬步交叉壓測抓到 `DOUBLE > 0`。發生順序是這樣：

1. 某條規則用盡額度後，CPU 要求收回。
2. 裝置在翻 bank 之前，剛好用這條規則對 Mold 序號 N 觸發。
3. host 在同一批裡同時讀到 FIRED 與 BANK_COMMIT，先處理 reclaim，於是把序號 N 的訊號交還給 CPU。
4. CPU 對同一個訊號再下一單。

修法是讓**提交點（commit point）**本身帶資訊，並避免無關封包、重送或亂序封包倒退水位（規格對齊後續修正 C02）：

- Parser 必須先驗證乙太網路型別 `0x0800`、IPv4 UDP、符合設定的 `udp_port`、鎖定 10-byte MoldUDP64 `session`，以及 `mold_seq != 0` 且封包長度／`mold_count` 有效後，才更新序號水位。
- 裝置同時維護兩個**單調不減**水位：`last_mold_seq`（見過的最大有效 Mold 序號，作為舊 bank 歸屬上界）與 `contig_mold_seq`（已連續收齊的最大 Mold 序號，作為新 bank 歸屬下界）；`BANK_COMMIT` 的 `client_order_id` 攜帶 `last_mold_seq`、`price_ticks` 攜帶 `contig_mold_seq`（`HalDeviceModel`、`GoldenInterpreter`、`llts_hw_top.sv` 三邊逐位元一致）。
- host 端 `HwQuotaCoordinator` 對每個 `(rule, version)` 實例記錄 `(live_from, dead_after]` 歸屬視窗，無關封包、重送或舊序號絕不縮短已退役規則的歸屬區間，亂序／缺口會保留未決歸屬直到連續收齊為止，徹底消除 CPU 落後換 bank 時與硬體重複下單的競態。

修完之後 10 萬步 `DOUBLE=0`，且 SwMock 與 Verilator 在「落後換 bank + 穿插無關目的埠／session／重送／舊序號／缺口封包」回歸測試下均 0 重複下單。另外保留了 `naive_no_ownership` 負向對照：關掉序號歸屬時 `DOUBLE=605`，證明測試確實抓得到這個競態。

### 4. Drain 迴圈的重入

coordinator 在 `on_audit` 裡可能立刻 publish 新 bank，publish 又會產生新的稽核，造成迭代中的容器被追加，iterator 失效（ASan 抓到）。改成 swap-buffer 迴圈：一次拿走整批，處理期間的新稽核放進下一批，直到清空為止。

### 5. 隨機負向對照不一定會超賣

本來想用隨機壓測證明「CPU 與 FPGA 共用額度會超賣」，結果實測峰值曝險只有 84，沒有超過 100。隨機壓測不保證能撞到最壞交錯，所以改寫成**決定性**劇本 `spend_race`：

- naive 共用額度：曝險 200。
- 硬分割：曝險 100，CPU 被風控拒絕。

### 6. Host op 封包邊界原子性 vs 緊急 Kill／看門狗優先權（HAL-04 / C01 修正）

RTL 的 `BANK_SELECT`、規則表與樣板寫入只在 parser / patcher 都不忙（`!busy`）時才接受，使翻 bank 自然落在封包之間，不會撕裂單一封包的規則查找（`rtl_bank_flip_injected_mid_packet_lands_on_boundary` 在 beat 0..12 注入翻轉共 26 例，0 torn、0 diff）。

在規格對齊修正（HAL-04 / C01）中，**安全相關通道與封包邊界解耦**：
- 看門狗 `tick_acc = tick` **不再受 `op_ready` 或 `mmio_valid` 閘控**；即使 RX 100% 滿載連續背對背收包（0 idle beats），看門狗仍於 `wd_timeout` 精準跳脫，不會被封包吞掉。
- `HAL_ADDR_ARM_KILL` 與 `HAL_ADDR_HEARTBEAT` 具備緊急優先權（`mmio_urgent`），`op_ready = !busy || mmio_urgent`，在連續 RX 流量下寫入急停或心跳 **0 週期等待**、立刻鎖死 `hw_inline_risk_gate` 出口（已在傳輸中的 TX 幀仍完整送完不截斷）。
- 補上 `kill_audit_pending` / `wd_audit_pending` 鎖存器，確保急停／看門狗與 `RULE_FIRED` 同拍碰撞時稽核事件絕不遺失。

### 7. 增量 checksum 的奇數位移

TCP checksum 用 RFC 1624 增量更新。欄位若從奇數 byte 位移開始，貢獻值要先 byte-swap 再累加。160k 個 frame 和全量重算逐 byte 比對一致，才確定沒做錯。

### 8. 編譯器旗標分離

Verilator 生成的 C++ 無法通過本專案的 `-Wconversion -Wold-style-cast` 等嚴格警告，所以 `llts_rtl` 以 `-w` 編譯。不過 sanitizer 必須一致，否則 ASan 與 TSan 會因 ABI 不同而崩潰。因此把 sanitizer 旗標從 `llts_project_options` 拆成獨立的 `llts::sanitizers` interface，讓 `llts_rtl` 只吃 sanitizer、不吃警告。

---

## 四、驗證結果（全部實際執行）

| 驗收項目 | 結果 |
| :--- | :--- |
| golden / SwMock / ShmDevice(thread) / ShmDevice(process) 1M 封包 | **SHA-256 全相同**：tx=9,637、audits=124,206（fired 9,637 / blocked 114,149 / wd 8 / bank 401 / kill 11）；tx_sha256 `64d87fd243f07956…98088b83c2`（不變）、audit_sha256 `ee6178d9ddaa6d1c…c1ec4b83`（C02 修正 `BANK_COMMIT` 雙單調水位後更新，原 `d7847af1…c0b356919c`） |
| + Verilator RTL 1M 封包（seed 不同的另一份 tape） | **golden = SwMock = Shm(process) = RTL**：tx=9,524、audits=120,513；tx_sha256 `64c00028e2688a58…3648ba2`（不變）、audit_sha256 `83641bd0db45919c…41cab3e`（C02 修正後更新，原 `b72e3de7…c817b30`） |
| 增量 checksum vs 全量重算 | 160,000 frame 全一致 |
| 看門狗與連續 RX 緊急 Kill（HAL-04 / C01） | SwMock 468/468、RTL 102/102 次超過 5 ms 心跳缺口恰於第 5000 tick 鎖門；連續 100×100 B（0 idle beats）背對背串流下 `ARM_KILL` 與 `tick` 皆 **0 週期延遲**、0 閘門後誤送 |
| 防雙花交叉壓測與無關封包換 bank（C02） | SwMock+延遲 10 萬步、SwMock 10 萬步、Shm 2 萬步、**RTL 10 萬步**：`OVER=0 LEDGER=0 DUP=0 DOUBLE=0 UNKNOWN=0`，峰值曝險 ±100 = 上限；SwMock 與 RTL 落後換 bank 穿插無關埠／session／重送／舊序號／缺口封包回歸全通過（每訊號最多送一次） |
| 負向對照 | 共用額度：曝險 200 > 100；關掉序號歸屬：`DOUBLE=605` |
| Rule Compiler | round trip（手寫程式 + 300 個隨機程式）逐位元一致；25 個非法程式各自以預期訊息拒絕 |
| RTL lint | `verilator --lint-only -Wall`：**0 warning** |
| 建置 / 測試 | Debug（ASan+UBSan）、TSan（`halt_on_error=1`）、Release：**38/38 × 3 全綠**（含 Verilator），乾淨重建 0 warning |

---

## 五、實測數據（Release, Apple M3）

> 短操作一律批次計時（一次跑 1M），取 7 次的中位數；41.67 ns 的 tick 解析度不適合單次量測。

| 項目 | 數據 |
| :--- | :--- |
| golden 解譯器 | 29.9 ns/op（含 tape 生成與 compile） |
| SwMock | **13.9 ns/op**（72.1 M ops/s）；CAM miss 7.4 ns/frame；trigger → gate → patch → audit 16.1 ns/frame |
| ShmDevice（posted, pipelined） | thread 20.9 ns/op、process 20.8 ns/op（約 48 M ops/s） |
| ShmDevice 單筆往返（post → fire → host 拿到 TX） | thread 與 process 皆 P50 125 ns / P90 167 ns / P99 208 ns；max 8.5 µs（thread）、17.1 µs（process），為 macOS 排程造成 |
| Rule Compiler | 16 規則 compile 11.3 µs、disassemble 15.8 µs |
| **RTL first RX byte → first TX byte** | **18 cycles（min = max，10,000 筆）** |
| 換算（**假設頻率**，未合成） | @250 MHz **72.0 ns**；@322.26 MHz **55.9 ns** |
| 最後關鍵 byte（beat 12）→ first TX byte | 6 cycles（@322.26 MHz 18.6 ns） |
| first RX → last TX byte | 30 cycles |
| Verilator 模擬速度（Release、單執行緒） | 8.1 M cycles/s；一次一包 509 k packets/s、back-to-back 串流 553 k packets/s（Debug+ASan 約 3.5 M cycles/s） |

---

## 六、RTL 架構與波形解讀

```
AXI4-Stream RX (64-bit/beat)
  → axi_eth_rx_parser   逐 beat 擷取欄位；beat 7 輸出 Mold seq；beat 12 輸出 md_valid
  → hw_trigger_cam      C1：16 個比較器並行；C2：priority encoder + 讀取欄位
  → hw_inline_risk_gate G1：算阻擋原因、fire、更新 CAM（consumed / one_shot），組稽核欄位
  → tx_template_patcher P1：算 checksum 貢獻與 seq_next；P2：折疊 checksum；之後逐 beat 輸出並依 lane 套補丁
  → AXI4-Stream TX
llts_hw_top：MMIO 解碼、5 ms 看門狗、last_mold_seq、稽核仲裁（gate > mmio > tick）→ DMA audit
```

下面是 `bench_phase5_rtl --waveform` 的 ASCII 波形，擷取一個觸發封包（cycle 390 = RX beat 0）：

```
cycle 390..402  rx=1                 13 個 RX beat（402 拍 tlast）
cycle 403       md=1                 parser 輸出最後欄位（price 在 beat 12）
cycle 404       c1=1                 16 路比較
cycle 405       c2=1                 priority encode，選出 slot
cycle 406       fire=1               風控閘門通過
cycle 407       txb=1 aud=1          patcher P1 開始；稽核 RULE_FIRED 送出
cycle 408       txb=1                P2 折疊 checksum
cycle 409..421  tx=1                 13 個 TX beat（421 拍 tlast）
cycle 422       rdy=1                op_ready：host MMIO / tick 可以進來
```

因此 first RX byte（390）→ first TX byte（409）是 **18 個週期間隔**。其中 12 個是吃完 100 B 封包所需的 beat 數，屬於線速的物理下限；真正的邏輯延遲只有 6 個 pipeline 暫存器。觸發所需的價格欄位位於 ITCH 末端（beat 12），所以無法提早觸發。若改成在 beat 7–8 就能判斷的欄位（例如只看 side/stock），延遲還能再減約 5 cycles。

---

## 七、限制（如實列出）

- **沒有合成、沒有時序收斂**：250 / 322.26 MHz 是假設；16 路 64-bit 比較器與 priority encoder 能否在 322 MHz 一拍完成，未經驗證。
- TX 端假設 MAC 永遠 ready（沒有 `tready` 反壓）。
- 非緊急 host op（`BANK_SELECT`、規則表、樣板）仍延後到封包邊界以防撕裂查找（緊急 `ARM_KILL` / `HEARTBEAT` 與看門狗 `tick` 已改為 0 週期直通）；樣板 ≤ 104 B 才能在 back-to-back 觸發下維持線速。
- 一個封包最多下一單（slot 最小者勝出）。
- cut-through 在觸發前**不檢查 FCS / CRC**，壞封包仍可能觸發（真實系統要靠後續撤單或 MAC 層丟棄）。
- ShmDevice 的 MMIO 與 RX 走同一條 pipe，因此彼此序列化；且模擬模型的時間推進仍由 host 呼叫 `tick()` 驅動（實體板卡需接自由運行的板端時鐘分頻脈衝）。
- GitHub Actions CI（`.github/workflows/ci.yml`）於每次 push / PR 執行 schema `--check` 與文件建置；非 RTL 的 macOS Debug/TSan/Release CTest 只在手動觸發時執行，不跑 Verilator。RTL 目標由合併前的本機完整回歸（`scripts/regression.sh`，需安裝 Verilator）執行。

---

## 八、Verilator 安裝與執行

```bash
brew install verilator          # 實測版本 Verilator 5.054 2026-11-01
verilator --version
cmake -S . -B build/release -G Ninja -DCMAKE_BUILD_TYPE=Release   # 自動 find_package(verilator)
cmake --build build/release
ctest --test-dir build/release -R phase5 --output-on-failure
./build/release/bench_phase5
./build/release/bench_phase5_rtl --waveform /tmp/wave.txt --vcd /tmp/wave.vcd
```

---

相關文件：[Phase 4 報告](/roadmap/phase-4)｜[軟硬體整合 HAL 與 RTL 規格](/specs/hw-sw-codesign)｜[各階段實測報告索引](/roadmap/reports#phase-5)｜[路線圖與量測尺規](/roadmap/phases)
