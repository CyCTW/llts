# LLTS — Low-Latency Trading System Framework

一個從零打造、兼顧工業級架構完整性與深度工程學習的低延遲交易系統框架（C++20/23 + Python + SystemVerilog/Verilator）。

## 已拍板架構決策

- **目標市場與協定模型**：純傳統集中式交易所二進位模型（ITCH / OUCH / FIX + 自建 FIFO 模擬撮合器；SBE 規劃中、尚未實作）
- **核心語言**：C++20/23（核心與模擬器）+ Python（分析、控制面腳本與測試編排）
- **開發與驗證環境**：macOS（Apple Silicon）全程開發與驗證（強化 ARM64 弱記憶體序驗證、零動態配置、確定性重播、相對加速比與 Verilator RTL 週期精確模擬；Linux 專屬 OS/Kernel Bypass 層預留抽象介面）
- **軟硬體整合**：HAL 四通道契約 + 軟體模擬 + Verilator SystemVerilog RTL 聯合模擬；軟體模擬裝置已接入 `llts_node`（`hw-sim` 程序），RTL 仍是獨立驗證平台

> **文件唯一事實來源（BLD-05）**：現行架構規格、協定契約與 Phase 0–6 完整實測報告統一維護於 `website/`（線上版：<https://cyctw.github.io/llts/>、全專案總結：<https://cyctw.github.io/llts/roadmap/summary>）。`docs/architecture-plan.md` 與 `docs/phase0-learning-notes.md`–`docs/phase6-learning-notes.md` 保留為歷史藍圖與離線摘要，若有出入以 `website/` 為準。

## 快速建置與驗證（macOS Apple Silicon / Linux）

**合併前必須在本機跑完整回歸**：在乾淨的工作區、以 PR 的最終 commit 執行 `scripts/regression.sh`（Debug ASan+UBSan / TSan / Release、RTL、混沌、重播比對），三種組態都通過且 0 warning，並以 `npm run docs:build` 建置文件，才能合併。之後若再有 commit，就要重跑。RTL 測試需要安裝 Verilator。

GitHub Actions CI（`.github/workflows/ci.yml`）於每次 push / PR 只執行 `gen_schema.py --check` 與 VitePress 文件建置。macOS Debug / TSan / Release 的非 RTL CTest 只在手動觸發（Actions → CI → Run workflow）時執行。

```bash
# 重新生成（或驗證）單一事實來源通用訊息格式（4 份輸出：
# include/llts/protocol/canonical_events.hpp、scripts/codegen/llts_events.py、
# include/llts/hal/hal_constants.hpp、rtl/llts_pkg.sv；同時由 CTest test_schema_codegen_check 強制把關）
python3 scripts/codegen/gen_schema.py --check

# 1. Debug（ASan + UBSan）完整單元測試、黃金撤單競態與 100 萬事件重播
cmake -S . -B build-debug -G Ninja -DCMAKE_BUILD_TYPE=Debug
cmake --build build-debug
ctest --test-dir build-debug --output-on-failure

# 2. TSan 無鎖併發與慢消費者套圈壓力測試
cmake -S . -B build-tsan -G Ninja -DCMAKE_BUILD_TYPE=TSan
cmake --build build-tsan
ctest --test-dir build-tsan --output-on-failure

# 3. Release（-O3）測試與 Microbenchmarks
cmake -S . -B build-release -G Ninja -DCMAKE_BUILD_TYPE=Release
cmake --build build-release
ctest --test-dir build-release --output-on-failure
./build-release/bench_phase0
./build-release/bench_phase1
./build-release/bench_phase2
./build-release/bench_phase3   # A/B 仲裁、跨程序 SHM Ring、FIX vs OUCH、HA failover、10 程序節點 T2T
./build-release/bench_phase4   # 開迴路壓測、Sparse Burst + dry_run、零拷貝 transport、單變量 A/B、節點急停/殺策略/soak
```

## Phase 3：多程序節點

```bash
# 啟動 supervisor + 10 個工作程序（Stage 0–5，預設 LOCKED，Stage 5 才 ARM）
./build-release/llts_node supervisor --duration-ms 5000

# 熱路徑忙等模式（量 tick-to-trade）
./build-release/llts_node supervisor --duration-ms 5000 --spin

# 混沌模式：依序 kill -9 strategy / core / md-gw / FIX ord-gw / journald，觀察隔離與恢復
./build-release/llts_node supervisor --duration-ms 10000 --chaos
```

停止：在終端按 Ctrl-C，或執行 `./build-release/llts_node ctl <tag> stop`。節點會先撤掉全部掛單並確認、對帳、寫完日誌才結束；還有單沒確認時結束碼為 6 並逐筆列出（見[停止節點](website/architecture/process-lifecycle.md#停止節點)）。

選項：`--run-dir DIR`（journal 與 boot_epoch 所在目錄，預設 `/tmp/llts-run-<tag>`）、`--tag HEX`（SHM 名稱前綴，最多 6 個十六進位字元）。打錯的參數會拒絕啟動。

帳戶與連線的訊息上限（預設不限）：

```bash
# 帳戶與每條連線各 200 筆/s，20% 只給撤單；沒設速率的策略平分剩下的額度
./examples/node_message_limits.sh
```

選項與規則見網站的「核心子系統、風控與 OMS」一頁的「帳戶與連線的訊息上限」。

## Phase 4：開迴路壓測、Cache Warming、Kernel-Bypass 抽象

```bash
# 開迴路 ~50 萬筆/s 行情（420k 步/s × ~1.2 msg/步）連跑 10 分鐘，結尾印出 drained 對帳與開迴路延遲
./build-release/llts_node supervisor --md-rate 420000 --quote-interval-us 2000 --duration-ms 600000

# 1,000 次急停（一半走 ctrl 指令、一半直接寫 SHM trading_state），量 ord-gw 兩個出口閘門鎖住的延遲
./build-release/llts_node supervisor --duration-ms 500 --kill-drill 1000

# 殺 strategy0 10 次，量 strategy1 在故障窗內/外的 P99
./build-release/llts_node supervisor --duration-ms 500 --strategy-kill-drill 10

# 基準：--sections 12345 --trials 9 --soak-ms 30000 --md-rate 420000 --kill-drill 1000
./build-release/bench_phase4
```

新選項：`--md-rate STEPS_PER_SEC`（模擬交易所改為開迴路排程）、`--quote-interval-us N`（策略報價節流）、`--kill-drill N`、`--strategy-kill-drill K`。

## Phase 5：HAL、Rule Compiler、額度防雙花、Verilator RTL

RTL 聯合模擬需要 **Verilator 5.x**（實測 `Verilator 5.054`，macOS 以 `brew install verilator` 安裝）。CMake 會自動 `find_package(verilator)`；找不到時只跳過 `llts_rtl`、`test_phase5_rtl_cosim`、`test_phase5_rtl_lint`、`bench_phase5_rtl`，其他目標照常建置。

```bash
brew install verilator && verilator --version        # Verilator 5.054
# 0 warning（亦由 ctest 的 test_phase5_rtl_lint 執行）
verilator --lint-only -Wall --top-module llts_hw_top rtl/llts_pkg.sv rtl/axi_eth_rx_parser.sv \
  rtl/hw_trigger_cam.sv rtl/hw_inline_risk_gate.sv rtl/tx_template_patcher.sv rtl/llts_hw_top.sv

# 1M 封包：golden / SwMock / ShmDevice（含 llts_node hw-sim 子程序）/ Verilator RTL 逐位元比對；10 萬步防雙花交叉壓測
ctest --test-dir build-release -R phase5 --output-on-failure

# 單獨啟動 SHM 硬體模擬程序（ShmDevice PROCESS 模式會自動 spawn）
./build-release/llts_node hw-sim /llts-hw-demo

# 基準：軟體後端 ns/op 與 SHM 往返；RTL 週期數、250/322.26 MHz（假設）換算、模擬速度與 ASCII / VCD 波形
./build-release/bench_phase5
./build-release/bench_phase5_rtl --waveform /tmp/wave.txt --vcd /tmp/wave.vcd
```

實測（M3）：首 RX byte → 首 TX byte **18 cycles**（@322.26 MHz 假設 55.9 ns）；SwMock 13.9 ns/op；Verilator 8.1 M cycles/s。詳見 [docs/phase5-learning-notes.md](docs/phase5-learning-notes.md)、[docs/phase6-learning-notes.md](docs/phase6-learning-notes.md)；全專案總結見 <https://cyctw.github.io/llts/roadmap/summary>。

## Phase 6：微結構回測、Markout、混沌套件、一鍵回歸

```bash
# 錄製 L3 行情（Phase 1 合成流量 -> ExchangeSimulator -> ITCH），再用同一份交易程式碼回測
./build-release/llts_backtest record --out /tmp/rec.bin --steps 1000000
./build-release/llts_backtest run --in /tmp/rec.bin --strategy mm --venue L2-prorata --latency measured
#   --venue full|L3|L2-front|L2-prorata|L2-back   --latency zero|measured|<ns>   --fills-csv PATH

# 完整研究矩陣（2 策略 x 延遲 x 5 種佇列模型 + 延遲掃描）-> fills.csv / runs.csv -> SVG markout 曲線
./build-release/llts_backtest study --steps 1000000 --out-dir /tmp/p6
python3 tools/markout/markout_report.py --fills /tmp/p6/fills.csv --out-dir /tmp/p6 --md-out /tmp/p6/summary.md

# 21 個生產災難混沌情境（注入 + 不變量 + 自動判定），輸出摘要表
scripts/chaos/run_chaos.sh                 # 或 ./build-release/llts_chaos --list / --only S04,S10

# 一個指令跑完 Debug(ASan+UBSan) / TSan / Release：乾淨建置、0 warning、Phase 0-6 全部 CTest、
# RTL 共模擬 + lint、確定性重播比對、混沌套件 -> regression_summary.md
scripts/regression.sh

./build-release/bench_phase6               # 回測吞吐、每筆 markout 成本、混沌套件時間
```

實測（M3）：零延遲全可見回測與 Phase 1 閉環 SHA-256 逐位元相同；佇列回測 6.12 M events/s；21/21 混沌情境通過。詳見 [docs/phase6-learning-notes.md](docs/phase6-learning-notes.md) 與 [全專案總結](https://cyctw.github.io/llts/roadmap/summary)。

### 測試留下的程序與檔案

測試啟動的節點會跟著測試程式結束，不論測試是失敗、當掉、被 `SIGKILL`、ctest 逾時，或回歸被 Ctrl-C 中止：

- 測試設定環境變數 `LLTS_NODE_EXIT_WITH=PID[:啟動時間]`，節點的 supervisor 每 100 ms 檢查一次，該程序不在了就停止整個節點。**預設不設定，正式節點的行為不變。** 指定的程序不存在時，節點拒絕啟動。
- 每個測試程式的檔案都在 `<build>/test-run/<測試>-<PID>-XXXXXX/`。另一個小程式 `llts_test_guard` 等測試與它的子程序都離開後，刪除這個目錄與該節點的共享記憶體；20 秒後還沒停的，確認 PID 與啟動時間相符才強制結束。只處理這次測試自己建立的東西。
- 失敗時，紀錄檔與部分 journal 留在 `<build>/test-failures/<測試>/`，最多 64 MB，`README.txt` 列出留下與沒留下的檔案。同一個測試下次失敗時覆蓋，重新建置該目錄時一併清掉。
- 單一測試最多寫 4096 MB（`LLTS_TEST_MAX_MB`）、最長 3600 秒（`LLTS_TEST_MAX_SECONDS`），超過就結束該測試；0 表示不限。
- `scripts/regression.sh` 在每種組態結束後確認沒有殘留程序與目錄，有就判定失敗（摘要的「Left behind」欄）。
