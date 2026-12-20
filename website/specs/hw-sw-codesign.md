# 軟硬體整合 HAL 與 Verilator RTL 規格

當軟體快路徑經過無鎖化、零配置與 Kernel Bypass 調校後，瓶頸將觸及 PCIe 往返與 CPU 快取階層的物理極限（通常約 1–3 µs wire-to-wire）。若要突破至 **100–300 奈秒級** 反應速度，必須將極簡的特定條件觸發下推至硬體（FPGA / SmartNIC）。

LLTS 的軟硬體整合設計核心哲學是 **「大腦皮質 vs 脊髓反射弧」**，並以**零實體板卡成本**透過 **C++20 HAL 契約 + Verilator SystemVerilog RTL 週期精確聯合模擬**，讓開發者完整掌握工業級軟硬體協同與防腦裂安全協定。

---

## 一、分工原則：大腦皮質（軟體）vs 脊髓反射弧（硬體）

| 角色 | 歸屬平面 | 核心職責 | 明確不做什麼 |
| :--- | :--- | :--- | :--- |
| **大腦皮質**<br>*(Software Core + Rule Compiler)* | SW Hot Path & Control Path | • 維護完整深度委託簿、跨市場 Alpha 模型與複雜做市定價<br>• 持有系統唯一帳務權威（OMS / PnL / 總部位 / 對帳）<br>• 將策略條件編譯為定長硬體觸發規則（`HalTriggerRule`）與預組交易所封包樣板（`HalOrderTemplate`）<br>• 預先通過靜態風控與額度切分，透過 Double-Bank 原子換表武裝硬體<br>• 定期餵養硬體心跳看門狗，並消費 DMA Audit Ring 入帳硬體成交 | 不與硬體搶奪同一條百奈秒 Cut-Through 觸發路徑 |
| **脊髓反射弧**<br>*(Hardware Fast Path / RTL)* | HW Fast Path (FPGA / Verilator) | • 線速 Cut-Through 解析網路封包（無須等完整封包進主機 RAM）<br>• 以並行 CAM 單週期比對預武裝規則<br>• 通過硬體 Inline 風控閘門（預扣額度、Kill Flag、Watchdog、One-Shot）<br>• 直接從樣板補齊序號、價格、TCP/UDP Checksum 並於 TX MAC 發射<br>• 同步透過 DMA Audit Ring 回報觸發詳情給軟體 OMS | **絕不自行推導策略、絕不自行調升額度、絕不在失去軟體心跳後繼續開火** |

---

## 二、HAL 四通道 C++20 記憶體佈局規格

軟體層與硬體層之間的全部互動嚴格收斂為 **四個硬體抽象層（HAL）通道**，無論底層後端是軟體模擬（`SwEmulatedHal`）、共享記憶體行程（`ShmDevice`）、Verilator RTL 模擬（`VerilatorDevice`）抑或真實 PCIe FPGA（`PcieDevice`），上層 `llts-core` 呼叫的都是完全相同的四通道契約：

```mermaid
flowchart LR
    subgraph SW["軟體層 (llts-core + Rule Compiler)"]
        RC["Rule Compiler<br/>(靜態風控 & 額度預扣)"]
        OMS["OMS & Risk Ledger"]
        WD_FEED["Watchdog Heartbeat<br/>(每 1ms 餵狗)"]
    end

    subgraph HAL["HAL 四通道契約"]
        CH1["通道 1: HalControlRegisters<br/>(MMIO BAR0 控制/狀態/急停/看門狗)"]
        CH2["通道 2: HalTriggerRule[2][N]<br/>(Double-Bank 原子換表規則表)"]
        CH3["通道 3: HalOrderTemplate[M]<br/>(預組交易所二進位封包樣板)"]
        CH4["通道 4: HalAuditEvent Ring<br/>(硬體→軟體 DMA 單向稽核佇列)"]
    end

    subgraph HW["硬體快路徑 (SwMock / Shm / Verilator RTL / FPGA)"]
        RTL["RX Parser → Trigger CAM →<br/>HW Risk Gate → TX Patcher"]
    end

    WD_FEED -->|"MMIO Write"| CH1
    RC -->|"Stage Inactive Bank"| CH2
    RC -->|"Pre-build Packets"| CH3
    RC -->|"Atomic Bank Flip"| CH1
    CH1 --> RTL
    CH2 --> RTL
    CH3 --> RTL
    RTL -->|"DMA Push"| CH4
    CH4 -->|"Poll & Reconcile"| OMS
```

### 通道 1：`HalControlRegisters`（MMIO BAR0 控制與狀態暫存器）

```cpp
struct alignas(64) HalControlRegisters {
    // --- Software -> Hardware (Control Plane / MMIO Write) ---
    uint32_t magic;                // 固定識別魔數 0x4C4C5453 ("LLTS")
    uint32_t schema_ver;           // HAL 契約版本號
    uint32_t global_arm;           // 0 = DISARMED (安全鎖定), 1 = ARMED
    uint32_t kill_switch;          // 1 = 硬體立即拉閘鎖死 TX (L5 Kill Switch)
    uint32_t active_bank_select;   // 0 或 1: 單次 32-bit 原子寫入完成 Double-Bank 切換
    uint32_t active_bank_version;  // 軟體單調遞增版號，隨 Audit 回報驗證
    uint64_t sw_heartbeat_seq;     // 軟體每 ~1ms 遞增寫入，重置硬體 5ms 看門狗計數器
    uint64_t hw_quota_epoch;       // 額度切分代數，防舊規則殘留

    // --- Hardware -> Software (Read-Only Telemetry / Status) ---
    uint32_t hw_status_flags;      // bit0=ARMED, bit1=KILLED, bit2=WATCHDOG_TRIPPED
    uint32_t hw_active_bank_ack;   // 硬體確認當前生效之 Bank (0/1)
    uint64_t hw_fired_count;       // 累計硬體觸發送單次數
    uint64_t hw_blocked_count;     // 累計遭硬體風控/額度/看門狗攔截次數
    uint64_t hw_last_rx_ts_ns;     // 最近一筆收包之硬體 PTP 時戳
};
static_assert(sizeof(HalControlRegisters) == 64);
```

### 通道 2：`HalTriggerRule`（Double-Bank 原子換表規則項目）

硬體內部配置 **Bank 0 與 Bank 1 兩套完整規則記憶體**。軟體永遠只寫入**非活躍（Inactive）Bank**；寫入完畢後，對 `active_bank_select` 執行一次 32-bit 原子寫入，硬體在**下一個封包邊界（Packet Boundary）**無縫切換生效規則，徹底消除「規則改寫一半時被行情命中」的半更新撕裂問題。

```cpp
struct alignas(64) HalTriggerRule {
    uint32_t instrument_id;        // [0..3]   目標商品 ID
    uint16_t rule_id;              // [4..5]   規則槽位編號
    uint16_t template_id;          // [6..7]   命中後欲發射之封包樣板編號
    int64_t  trigger_price_ticks;  // [8..15]  觸發門檻價格
    int32_t  min_trigger_qty;      // [16..19] 觸發最小盤口量門檻
    int32_t  allocated_qty_quota;  // [20..23] 本規則專屬「已預扣」硬體額度上限
    int32_t  consumed_qty;         // [24..27] 硬體端已消耗量 (硬體單獨遞增)
    uint8_t  enabled;              // [28]     0=停用, 1=啟用
    uint8_t  compare_op;           // [29]     0: <=, 1: >= (例如賣一價 <= 門檻即狙擊買進)
    uint8_t  trigger_side;         // [30]     監看行情側 (0=Bid, 1=Ask)
    uint8_t  one_shot;             // [31]     1 = 觸發一次後硬體立即將 enabled 清零自鎖
    uint64_t base_client_order_id; // [32..39] 預配給本規則之 ClientOrderId 基底
    uint64_t rule_epoch;           // [40..47] 所屬規則版號
    uint64_t reserved[2];          // [48..63] 補齊 64B 對齊
};
static_assert(sizeof(HalTriggerRule) == 64);
```

### 通道 3：`HalOrderTemplate`（預組封包樣板，256 Bytes）

為了在 35 cycles 內將委託發出網路，硬體不會從零組裝 Ethernet/IP/TCP/OUCH 標頭，而是預先由軟體填妥所有靜態位元組（目的 MAC、IP、Port、Account、Symbol、Side），硬體僅在觸發當下動態修補（Patch）**價格、數量、`ClientOrderId`、TCP Seq/Ack 與增量 Checksum**：

```cpp
struct alignas(64) HalOrderTemplate {
    uint16_t template_id;          // 樣板編號
    uint16_t frame_length;         // 完整 Ethernet Frame 長度 (<= 224B)
    uint16_t clordid_offset;       // ClientOrderId 在封包內的 byte 位移
    uint16_t price_offset;         // 委託價在封包內的 byte 位移
    uint16_t qty_offset;           // 委託量在封包內的 byte 位移
    uint16_t tcp_seq_offset;       // TCP Sequence Number 位移
    uint16_t ip_csum_offset;       // IPv4 / TCP Checksum 位移
    uint16_t flags;                // 樣板協定型態 (OUCH / SBE / FIX-Bin)
    uint8_t  frame_bytes[240];     // 預組靜態二進位封包內容
};
static_assert(sizeof(HalOrderTemplate) == 256);
```

### 通道 4：`HalAuditEvent`（硬體 → 軟體 DMA 單向稽核 Ring）

與[內部二進位協定](/specs/canonical-protocol)中定義的 64B `HwAuditEvent` 完全同構：硬體每觸發一次發單、攔截一次異常、完成一次 Bank 切換或觸發看門狗，皆透過 DMA Ring 推送事件給 `llts-core` 並由 `llts-journald` 落盤，讓硬體行為 100% 納入事件溯源與重播體系。

---

## 三、防腦裂與防雙重花用安全協定

軟硬體混合系統最致命的風險是 **雙重花用（Double-Spend / Over-Position）**：若帳戶最大多頭上限為 100 股，CPU 與 FPGA 各自看到目前持倉為 0，於同一微秒內分別送出 100 股買單，結果成交 200 股直接擊穿風控！

LLTS 透過三大硬性安全協定從數學上徹底消滅腦裂超額：

### 1. CPU / FPGA 額度硬分割與預扣（Hard Quota Partitioning）
- **嚴禁共享浮動額度**：假設某標的帳戶上限為 `MaxLong = 100`，`llts-core` 欲武裝 FPGA 規則時，必須先在軟體風控帳本中**硬性預扣**（例如切出 40 股至 `hw_reserved_buy = 40`，使軟體端可用額度立刻降為 `100 - 40 = 60`），再將 `allocated_qty_quota = 40` 寫入 `HalTriggerRule`。
- 此後無論同一奈秒內軟硬體如何併發送單，總多頭曝險恆滿足不等式：

```text
Position + SwPendingBuy + HwReservedBuy <= MaxLong
Position - SwPendingSell - HwReservedSell >= MaxShort
```

#### 額度收回與調整的四步不可跳過流程（Freeze → Drain → Reconcile → Reclaim）

當軟體欲收回分配給硬體的 40 股額度時，**嚴禁直接將 `hw_reserved_buy` 歸零**（可能有一筆硬體單正在 DMA 路上！），必須嚴格依序執行四步驟：

```mermaid
flowchart LR
    S1["1. 凍結 (Freeze)<br/>寫入停用 Bank 並原子切換<br/>確認 hw_active_bank_ack 更新"] --> S2["2. 排清 (Drain)<br/>消費完畢 DMA Audit Ring<br/>直到讀過 bank_version 切換確認事件"]
    S2 --> S3["3. 對帳 (Reconcile)<br/>將所有硬體已發射之委託<br/>轉入軟體 OMS PendingBuy 帳本"]
    S3 --> S4["4. 收回 (Reclaim)<br/>僅釋放「確實未被硬體消耗」之餘額<br/>歸還至軟體可用額度"]
```

### 2. `one_shot = 1` 觸發自鎖（Anti-Runaway Guard）
- 所有預設下發的硬體規則皆強制設定 **`one_shot = 1`**。
- 只要某條規則被行情命中並成功發射一筆委託，硬體邏輯在**同一個時脈週期內立即將該規則的 `enabled` 位元清零（自鎖）**。
- 即使網路出現封包風暴或連續 1,000 筆滿足條件的價格跳動，硬體也絕不會連發失控；必須等待軟體端消費 `HwAuditEvent`、完成帳務檢視並顯式透過新 Bank 重新武裝後，才能再次觸發。

### 3. 5ms 軟體心跳硬體看門狗（Hardware Dead-Man's Switch）
- 軟體核心（`llts-core`）每 `1 ms` 遞增寫入 `HalControlRegisters.sw_heartbeat_seq`。
- 硬體內部維護一個單調倒數計數器（設定為 **5 ms**，於 322.26 MHz 下約 `1,611,300 cycles`）。
- 一旦軟體發生核心崩潰、OS 掛起、PCIe 異常或死鎖導致超過 5 ms 未更新心跳，硬體看門狗**無需任何軟體介入，於單週期內自動拉起 `WATCHDOG_TRIPPED` 並物理封鎖 TX 發射閘門**，防止失去大腦監控的 FPGA 成為脫韁野馬。

---

## 四、四階段硬體模擬演進與 4 模組 SystemVerilog RTL

LLTS 絕不在 Phase 0 就急於跳入 Verilog 除錯，而是採循序漸進的四階段演進，每一階段皆共用相同的 HAL 契約與 100% 相同的自動化測試向量（含 Day-1 黃金撤單競態與軟硬體交叉壓測）：

| 演進階段 | HAL 後端實作 | 核心驗證目標 | 晉級驗收門檻 |
| :--- | :--- | :--- | :--- |
| **Stage A** | **`SwEmulatedHal`** *(純 C++ 進程內)* | 驗證 Rule Compiler 靜態風控、Double-Bank 換表、額度硬分割四步收回與 OMS 接管入帳邏輯 | 10 萬次交叉壓測 0 超額、0 腦裂；與 Replay 100% Bit-identical |
| **Stage B** | **`ShmDevice`** *(獨立 `llts-hw-sim` 行程)* | 引入**旁聽模式（Passive Shadow / Snooping）**：硬體程序獨立旁聽行情並計算預期觸發，與軟體參考模型比對但不真正送單 | 100 萬筆行情向量旁聽決策與參考模型 **0 差異** |
| **Stage C** | **`VerilatorDevice`** *(SystemVerilog RTL 聯合模擬)* | 撰寫 4 模組可綜合 SystemVerilog RTL，以 Verilator 編譯為 C++ 週期精確模型掛載至 HAL，輸出 VCD/FST 波形分析每個 clock cycle | 100 萬～1,000 萬組向量 RTL 與軟體參考模型 **0 差異**；322.26 MHz 下 RX→TX 觸發 **< 35–64 cycles（~110–256 ns）**；斷心跳 5ms 內 100% 鎖門 |
| **Stage D** *(選配)* | **`PcieDevice`** *(實體 FPGA 板卡)* | 選配對接 Corundum / Xilinx Alveo 等真實 PCIe 10GbE/25GbE FPGA 板卡執行線速驗證 | 實機光纖迴環量測 wire-to-wire 次微秒延遲 |

### 4 模組可綜合 SystemVerilog RTL 架構與週期預算

以 10GbE 64-bit AXI4-Stream 匯流排（時脈頻率 **322.26 MHz**，每週期 **3.103 ns**，吞吐 20.6 Gbps 餘裕）為基準，四個可綜合 RTL 模組採全管線 Cut-Through 設計：

```mermaid
flowchart LR
    RX["AXI4-Stream RX<br/>(64-bit @ 322.26 MHz)"] --> M1["1. axi_eth_rx_parser<br/>(邊界解碼 Eth/IP/UDP/ITCH)<br/>~8 cycles"]
    M1 --> M2["2. hw_trigger_cam<br/>(並行 CAM 規則比對<br/>Double-Bank + One-Shot)<br/>~4 cycles"]
    M2 --> M3["3. hw_inline_risk_gate<br/>(預扣額度 / Kill /<br/>5ms Watchdog 硬體閘門)<br/>~3 cycles"]
    M3 --> M4["4. tx_template_patcher<br/>(樣板讀取 / 動態填值 /<br/>增量 Checksum 輸出)<br/>~12 cycles"]
    M4 --> TX["AXI4-Stream TX<br/>(發射至 10GbE MAC)"]
    M3 -.->|"DMA Audit FIFO"| AUDIT["PCIe / Verilator<br/>HalAuditEvent Ring"]
```

| RTL 模組檔名 | 核心微架構設計 | 估計管線延遲 (322.26 MHz) |
| :--- | :--- | :--- |
| **`axi_eth_rx_parser.sv`** | 狀態機解析 64-bit AXI4-Stream Beat：直接於封包流過第 5–8 個 beat 時即時抽出 `instrument_id`、`side`、`price_ticks`、`qty` 與 `venue_seq`，**無需等待完整封包寫入 SRAM（Cut-Through）**。 | ~8 cycles (~25 ns) |
| **`hw_trigger_cam.sv`** | 並行檢索活躍 Bank 之 `HalTriggerRule` 陣列（以 Register File / BRAM 實作）；單週期完成商品比對、價格方向比較（`<=`/`>=`）與最小量檢查，命中時若 `one_shot == 1` 同步寫回清零 `enabled`。 | ~4 cycles (~12 ns) |
| **`hw_inline_risk_gate.sv`** | 強制串接於觸發與發射之間的物理安全門：同步驗證 `global_arm == 1`、`kill_switch == 0`、`!watchdog_tripped`、`consumed_qty + ord_qty <= allocated_qty_quota`；通過則遞增 `consumed_qty` 並同步推入 `HwAuditEvent` FIFO。 | ~3 cycles (~9 ns) |
| **`tx_template_patcher.sv`** | 依 `template_id` 讀取 BRAM 預組封包，於流式輸出至 TX MAC 過程中原地替換 `ClientOrderId`、價格、數量、TCP 序號與增量 Checksum（RFC 1624 單週期差量更新）。 | ~12–16 cycles (~37–50 ns) |
| **總計 Cut-Through 觸發延遲** | **封包關鍵欄位抵達至首個委託位元組離站（不含外部 PHY 延遲）** | **~27–31 cycles (~84–96 ns，嚴格 < 35 cycles / 110 ns 目標)** |

---

## 下一步閱讀

至此我們已完成從系統總覽、多程序生命週期、內部二進位協定、12 大核心模組到 HAL/Verilator RTL 的完整架構規格。最後一章將提供落地的實作順序、嚴謹量測尺規與避坑準則：[Phase 0–6 學習路線、尺規與避坑指南](/roadmap/phases)。
