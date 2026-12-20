# LLTS — Low-Latency Trading System Framework

一個從零打造、兼顧工業級架構完整性與深度工程學習的低延遲交易系統框架（C++20/23 + Python + SystemVerilog/Verilator）。

## 已拍板架構決策

- **目標市場與協定模型**：純傳統集中式交易所二進位模型（ITCH / OUCH / FIX / SBE + 自建 FIFO 模擬撮合器）
- **核心語言**：C++20/23（核心與模擬器）+ Python（分析、控制面腳本與測試編排）
- **開發與驗證環境**：macOS（Apple Silicon）全程開發與驗證（強化 ARM64 弱記憶體序驗證、零動態配置、確定性重播、相對加速比與 Verilator RTL 週期精確模擬；Linux 專屬 OS/Kernel Bypass 層預留抽象介面）
- **軟硬體整合**：HAL 四通道契約 + 軟體模擬 + Verilator SystemVerilog RTL 聯合模擬

完整架構設計與 Phase 0–6 學習路線圖請見 [docs/architecture-plan.md](docs/architecture-plan.md)。
