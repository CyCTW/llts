# LLTS — Low-Latency Trading System Framework

一個從零打造、兼顧工業級架構完整性與深度工程學習的低延遲交易系統框架（C++20/23 + Python + SystemVerilog/Verilator）。

## 已拍板架構決策

- **目標市場與協定模型**：純傳統集中式交易所二進位模型（ITCH / OUCH / FIX / SBE + 自建 FIFO 模擬撮合器）
- **核心語言**：C++20/23（核心與模擬器）+ Python（分析、控制面腳本與測試編排）
- **開發與驗證環境**：macOS（Apple Silicon）全程開發與驗證（強化 ARM64 弱記憶體序驗證、零動態配置、確定性重播、相對加速比與 Verilator RTL 週期精確模擬；Linux 專屬 OS/Kernel Bypass 層預留抽象介面）
- **軟硬體整合**：HAL 四通道契約 + 軟體模擬 + Verilator SystemVerilog RTL 聯合模擬

完整架構設計與 Phase 0–6 學習路線圖請見 [docs/architecture-plan.md](docs/architecture-plan.md)，Phase 0 / 1 / 2 實作細節與本機實測數據請見 [docs/phase0-learning-notes.md](docs/phase0-learning-notes.md)、[docs/phase1-learning-notes.md](docs/phase1-learning-notes.md)、[docs/phase2-learning-notes.md](docs/phase2-learning-notes.md)。

## 快速建置與驗證（macOS Apple Silicon / Linux）

```bash
# 重新生成（或驗證）單一事實來源通用訊息格式（C++ 與 Python）
python3 scripts/codegen/gen_schema.py --check

# 1. Debug（ASan + UBSan）完整單元測試、黃金撤單競態與 100 萬事件重播
cmake -S . -B build-debug -G Ninja -DCMAKE_BUILD_TYPE=Debug
cmake --build build-debug
ctest --test-dir build-debug --output-on-failure

# 2. TSan 無鎖併發與慢消費者套圈壓力測試
cmake -S . -B build-tsan -G Ninja -DCMAKE_BUILD_TYPE=TSan
cmake --build build-tsan
ctest --test-dir build-tsan --output-on-failure -R "test_concurrency_tsan|test_lockfree_rings|test_common_and_schema|test_python_interop|test_control_plane_rcu|test_persistence_and_gap_recovery|test_risk_and_kill_switch|test_crash_recovery_reconcile"

# 3. Release（-O3）測試與 Microbenchmarks
cmake -S . -B build-release -G Ninja -DCMAKE_BUILD_TYPE=Release
cmake --build build-release
ctest --test-dir build-release --output-on-failure
./build-release/bench_phase0
./build-release/bench_phase1
./build-release/bench_phase2
```
