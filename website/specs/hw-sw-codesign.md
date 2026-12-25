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

::: info 節點整合現況（HAL-01，組 C 決策 6 已拍板並實作）
硬體快路徑已組入多程序節點 `llts_node`：
- **`hw-sim` 成為 supervisor 受管槽位 11**（`Role::HW_SIM`），於 Stage 1 啟動並受心跳看門狗監控；裝置本體為 `hal::HalDeviceModel`（Phase 5 已證明與 Verilator RTL 逐位元相同）。**RTL 為選配**：`llts_node` 不連結 Verilator，RTL 仍由 Phase 5 聯合模擬測試獨立驗證。
- **`llts-core` 管理硬體額度與心跳**：`TradingCore` 內建 `HwCreditLedger`，以 `set_hw_reserved` 將額度硬分割給硬體；透過 `hwc` SHM 管線寫 MMIO（規則發布到非作用中 bank、`BANK_COMMIT`、看門狗逾時、UDP 埠、TX 模板、心跳餵狗、緊急 Kill）。Kill 跟隨下表的停止原因，任何一個成立就撤下規則。
- **稽核 Ring 入帳並落 WAL**：裝置先阻塞式推入 `hwa` 稽核事件、才寫出對應 TX 框；core 將 `RULE_FIRED` 的訂單以 `restore_order` 收編（venue 0、`kHwGatewayId = 62` clord），額度由 reserved 轉 pending、一次性規則剩餘額度釋回；`BANK_COMMIT` 收回已凍結版本的實例。發布與稽核分別以 `HW_PUBLISH` / `HW_AUDIT` 記錄寫入 journald，重播時重新套用。
- **行情與下單接線**：`exchange-sim` 將 MoldUDP64 行情鏡射到 `hwm`（`hw-sim` 拆成單訊息 ingress 框），硬體 TX 框經 `hwt` 回送 `exchange-sim` 的 venue 0 OUCH 會話。
- **重新同步**：core 新化身（含熱備接管）或新裝置世代時，先 arm=0 + Kill、等待 `hwc` 清空與 3 ms，再於非作用中 bank 發布空規則庫並重設看門狗與心跳。看門狗觸發後撤下規則並以 0→1 重新武裝（最快每 50 ms 一次）。
- **限制**：僅支援一次性（one-shot）規則、單一規則（`--hw-rule SIDE:le|ge:TRIGGER:QUOTA:QTY[:OFFSET]`）、同時最多一個存活實例、重新發布至少間隔 200 ms 且需 `hw_headroom >= quota`；行情 tap 為逐訊息拆分前端；硬體單與軟體單共用模擬 venue 0 的 OUCH 會話。
:::

#### 什麼時候撤下硬體規則 {#hw-stop}

裝置直接聽行情，不經過 `md-gw`，所以 `md-gw` 沒有可用的簿時，裝置仍會觸發。core 因此對硬體規則使用和軟體新單相同的條件。以下原因各自獨立，全部解除後才會重新布署；行情恢復只會解除 `market data` 這一項：

| 原因（狀態顯示的文字） | 條件 |
| :--- | :--- |
| `market data` | `md_synced` 為 0，或 core 還沒讀到重建後的簿；`md-gw` 或 core [自己被暫停過](/specs/core-modules#pause)也算 |
| `trading locked` | `TRADING` 不是 `ARMED` |
| `oob kill` | 操作人員的 OOB kill |
| `cancel only` | WAL 反壓或故障 |
| `killed` | 規則所屬策略被急停（虧損上限、連續拒單、操作人員），或帳戶、商品被急停 |
| `reconciling` | 正在對帳 |
| `shutdown` | 節點關閉中 |
| `strategy down` | 規則所屬策略的程序當掉或卡死，或策略群組的看門狗停用了該成員；策略重新啟動、舊委託與硬體額度都清掉、supervisor 重新 ARM 該策略後才解除 |

撤下時 core 對裝置拉起 kill 並發布空的規則庫，額度等 `BANK_COMMIT` 才釋放。重新布署是一個新版本的規則，額度依當時的部位重新計算。觸發價與價格偏移是 `--hw-rule` 設定的固定值，不含任何由訂單簿推算的數字，所以行情重新開始後仍是同一個觸發價；市場已經大幅移動時，要由操作人員調整設定。

**撤下之前仍可能送出的單。** 這段時間分成兩部分：

1. 從行情中斷到 `md_synced` 變 0：漏封包約 1 ms，[行情重新開始](/specs/core-modules#feed-restart)約 5 ms，停滯 250 ms，完全靜默 2 秒。
2. 從 `md_synced` 變 0 到裝置收到 kill：實測中位數 0.1 ms，九成在 0.4 ms 以內，最長 4.8 ms（171 次，預設模式）。機器嚴重過載時量到過 124 ms。

同一時間裝置上最多只有一條一次性規則，重新布署至少間隔 200 ms，所以第 2 部分每次最多再送出一筆（`QTY`）。送出的單照常以稽核紀錄入帳，計入部位與曝險。

**策略當掉到規則失效要多久。** supervisor 發現時先在共享記憶體立下旗標，core 每圈都看它，不必等指令送達：

| 情況 | 時間由什麼組成 | 實測（Release，當掉 10 次、卡死 10 次） |
| :--- | :--- | :--- |
| 策略當掉 | supervisor 主迴圈一圈（約 0.2 ms 加排程）＋ core 一圈＋裝置一圈 | 平均 1.0 ms，最長 1.6 ms |
| 策略卡死 | `--strategy-leash-ms`（預設 250 ms）＋同上 | 期限（測試設 500 ms）加 0.2 ms，最長加 0.4 ms |
| 策略卡死且 supervisor 也沒空處理 | core 自己每 1 ms 檢查該策略的心跳，期限相同 | 期限加約 1 ms |
| 撤規則途中 core 也當掉 | 裝置的看門狗（`--hw-wd-us`，預設 5 ms）先停用裝置，新的 core 再撤規則 | — |

這段時間內最多再送出一筆（`QTY`），照常入帳。策略的批撤要等硬體額度也收回才算完成，因此策略重新啟動後一定是新版本的規則，不會沿用舊的。

裝置只聽它第一個聽到的 MoldUDP64 session。行情換了 session 時，core 會重新設定裝置，否則它會忽略之後所有行情。行情沿用同一個 session 但從 1 重新編號時也會重新設定：裝置在 `BANK_COMMIT` 回報的兩個行情序號（最高、連續）隨 UDP 埠寫入歸零，不會停在重啟前的數字。這兩個序號只供診斷，規則比對與 core 的額度都不使用。

`llts_node ctl <tag> status` 在有設定規則時多一行：

```text
hardware rule: STOPPED by [market data]  stops: market data=3 trading locked=1  market data lost -> device off: last 0.120 ms, longest 0.350 ms, orders sent meanwhile=0
```

發生過策略當掉或卡死時，再多一行 `strategy lost -> device off`：從 supervisor 發現到裝置停用的時間，以及這段期間裝置送出的筆數。

### 通道 1：`HalControlRegisters`（128 Bytes MMIO BAR0 控制與狀態暫存器，HAL-02）

早期草案誤估總長為 64 B（實際欄位為 72 B）；實作採 **128 B BAR0**（`include/llts/hal/hal_contract.hpp`）並對每個暫存器加上編譯期 `offsetof` 斷言，確保 C++ 與 SystemVerilog 位址完全對齊：

```cpp
struct alignas(64) HalControlRegisters {
    // --- Software -> Hardware (Control / MMIO Write) ---
    uint32_t magic;                // 0x00  固定魔數 0x4C4C5453 ("LLTS")
    uint32_t schema_ver;           // 0x04  HAL 契約版本號
    uint32_t global_arm;           // 0x08  0 = DISARMED, 1 = ARMED
    uint32_t kill_switch;          // 0x0C  1 = 硬體立即拉閘鎖死 TX (L5 Kill Switch)
    uint32_t active_bank_select;   // 0x10  0 或 1: 單次原子寫入完成 Double-Bank 切換
    uint32_t active_bank_version;  // 0x14  軟體單調遞增版號，隨 Audit 回報驗證
    uint64_t sw_heartbeat_seq;     // 0x18  軟體定期遞增寫入，重置硬體看門狗計數器
    uint64_t hw_quota_epoch;       // 0x20  額度切分代數，防舊規則殘留

    // --- Hardware -> Software (Read-Only Telemetry / Status) ---
    uint32_t hw_status_flags;      // 0x28  bit0=ARMED, bit1=KILLED, bit2=WD_TRIPPED, bit3=MMIO_VIOLATION
    uint32_t hw_active_bank_ack;   // 0x2C  硬體確認當前生效之 Bank (0/1)
    uint64_t hw_fired_count;       // 0x30  累計硬體觸發送單次數
    uint64_t hw_blocked_count;     // 0x38  累計遭硬體風控/額度/看門狗攔截次數
    uint64_t hw_last_rx_ts_ns;     // 0x40  最近一筆收包之硬體時戳

    // --- Runtime Config & Reserved ---
    uint32_t cfg_wd_timeout_ticks; // 0x48  看門狗逾時門檻 (預設 5,000 ticks = 5 ms)
    uint32_t pad0;                 // 0x4C
    uint32_t cfg_tcp_seq_next;     // 0x50  下一個 TX TCP Sequence Number
    uint32_t pad1;                 // 0x54
    uint16_t cfg_udp_dst_port;     // 0x58  監聽行情 UDP 目的埠 (預設 15000)
    uint16_t pad2[3];              // 0x5A..0x5F
    uint64_t reserved[4];          // 0x60..0x7F 預留擴充
};
static_assert(sizeof(HalControlRegisters) == 128);
```

### 通道 2：`HalTriggerRule`（Double-Bank 原子換表規則項目，64 Bytes，HAL-03）

硬體內部配置 **Bank 0 與 Bank 1 兩套規則記憶體**（每 Bank 16 條規則）。軟體永遠只寫入**非活躍（Inactive）Bank**（誤寫活躍 Bank 會被硬體丟棄並拉起 `MMIO_VIOLATION`）；寫入完畢後寫入 `HAL_ADDR_BANK_SELECT`，硬體在**封包邊界**切換生效規則，並於 `BANK_COMMIT` 稽核攜帶經頻道與 MoldUDP64 session 驗證的單調最高序號（`client_order_id = last_mold_seq`）與連續水位（`price_ticks = contig_mold_seq`），防止無關封包、重送或亂序缺口導致 CPU 與硬體對同一訊號重複下單。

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
    uint8_t  compare_op;           // [29]     0: <=, 1: >=
    uint8_t  trigger_side;         // [30]     監看行情側 (0=Bid, 1=Ask)
    uint8_t  one_shot;             // [31]     1 = 觸發一次後硬體立即將 enabled 清零自鎖
    uint64_t base_client_order_id; // [32..39] 預配給本規則之 ClientOrderId 基底 (實際 = base + fired_count)
    uint64_t rule_epoch;           // [40..47] 所屬規則版號
    int32_t  order_qty;            // [48..51] 單次觸發下單數量
    int32_t  order_price_offset;   // [52..55] 相對觸發行情價之價格偏移 (ticks)
    uint32_t fired_count;          // [56..59] 硬體累計觸發次數 (用於遞增 ClOrdID)
    uint32_t reserved;             // [60..63] 補齊 64B 對齊
};
static_assert(sizeof(HalTriggerRule) == 64);
```

### 通道 3：`HalOrderTemplate`（預組封包樣板，256 Bytes，HAL-03）

硬體僅在觸發當下動態修補（Patch）**價格、數量、`ClientOrderId`、TCP Seq 與 RFC 1624 增量 Checksum**：

```cpp
struct alignas(64) HalOrderTemplate {
    uint16_t template_id;          // 樣板編號
    uint16_t frame_length;         // 完整 Ethernet Frame 長度 (60 <= frame_length <= 240B)
    uint16_t clordid_offset;       // ClientOrderId 在封包內的 byte 位移
    uint16_t price_offset;         // 委託價在封包內的 byte 位移
    uint16_t qty_offset;           // 委託量在封包內的 byte 位移
    uint16_t tcp_seq_offset;       // TCP Sequence Number 位移
    uint16_t ip_csum_offset;       // IPv4 Checksum 位移 (靜態，不重算)
    uint16_t flags;                // bit0 = 啟用 TCP Seq 與增量 TCP Checksum 修補
    uint8_t  frame_bytes[240];     // 預組靜態二進位封包內容
};
static_assert(sizeof(HalOrderTemplate) == 256);
```

### 通道 4：`HalAuditEvent`（硬體 → 軟體 DMA 單向稽核 Ring）

直接沿用[內部二進位協定](/specs/canonical-protocol)中定義的 64B `HwAuditEvent`（`src_id = 0x4857`），涵蓋 `RULE_FIRED`、`RISK_BLOCKED`、`WATCHDOG_TRIP`、`BANK_COMMIT` 與 `KILL_ASSERTED`。在獨立 HAL 驗證環境中由 `HwQuotaCoordinator` 消費並對帳；在 `llts_node` 中由 `llts-core` 的 `HwCreditLedger` 消費入帳，並以 `HW_AUDIT` 記錄落入 `llts-journald`（組 C 決策 6）。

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

### 3. 5ms 軟體心跳硬體看門狗與獨立急停優先權（HAL-04 / C01）
- 軟體核心定期寫入 `HalControlRegisters.sw_heartbeat_seq` 重置看門狗計數器（預設 `5,000` ticks，1 µs/tick = **5 ms**）。
- **RTL 獨立時間基準與急停優先權**：`rtl/llts_hw_top.sv` 中 `tick` 時基與 `HAL_ADDR_ARM_KILL`／`HAL_ADDR_HEARTBEAT` 皆**不受 `op_ready` 或連續滿載 RX 封包阻塞**——即使 100% 線速連續收包無任何空拍，看門狗仍於精確門檻週期拉起 `WATCHDOG_TRIPPED`、急停 MMIO 於 0 等待拍立即鎖存，且透過 pending audit 鎖存器保證與門控稽核同拍碰撞時不遺失 `KILL_ASSERTED` / `WATCHDOG_TRIP` 稽核；而換 Bank／規則寫入則仍於封包邊界仲裁以防規則撕裂。
- **模擬時基假設說明**：為讓 Golden、`SwMockDevice`、`ShmDevice` 與 `VerilatorDevice` 四套後端能逐位元比對，離線等價模擬以明確的 `tick(n)` 操作流推進 1 µs 時基（上實板 Stage D 時改接 FPGA 內部自由運行 1 µs 分頻脈衝即可直驅同一 `tick` 埠）。

---

## 四、四階段硬體模擬演進與 4 模組 SystemVerilog RTL

LLTS 採循序漸進的四階段演進，各階段共用相同 HAL 契約與自動化等價測試向量（HAL-05 / HAL-06）：

| 演進階段 | HAL 後端實作 | 核心驗證目標 | 實測驗收結果 |
| :--- | :--- | :--- | :--- |
| **Stage A** | **`SwMockDevice`** *(純 C++ 進程內)* | 驗證 Rule Compiler 靜態風控、Double-Bank 換表、額度硬分割四步收回與訊號歸屬（含 C02 無關封包／重送／亂序回歸） | 10 萬步交叉壓測 0 超額、0 雙發、0 重複；1M 封包與 Golden 100% Bit-identical |
| **Stage B** | **`ShmDevice`** *(獨立 `llts_node hw-sim` 行程)* | 完整跨程序 HAL 後端（真正產生 TX frame 與 DMA Audit，驗證強度高於單純旁聽模式） | 1M 封包與 Golden / `SwMockDevice` **0 差異** |
| **Stage C** | **`VerilatorDevice`** *(SystemVerilog RTL 聯合模擬)* | 4 模組可綜合 SystemVerilog RTL 週期精確聯合模擬（`verilator --lint-only -Wall` 0 警告） | 1M 封包 RTL 與 Golden / SwMock / Shm **0 差異**；首 RX beat → 首 TX beat 實測 **18 cycles**（邏輯 6 cycles）；連續 RX 下急停 0 拍等待、看門狗準時觸發 |
| **Stage D** *(選配)* | **`PcieDevice`** *(實體 FPGA 板卡)* | 選配對接實體 10GbE/25GbE FPGA 板卡，以自由運行時鐘分頻驅動 `tick` | 未實作（無實體板卡） |

### 4 模組可綜合 SystemVerilog RTL 架構與實測週期拆解（HAL-06）

以 10GbE 64-bit AXI4-Stream 匯流排（322.26 MHz，每週期 3.103 ns）為基準，四個可綜合 RTL 模組採全管線 Cut-Through 設計：

```mermaid
flowchart LR
    RX["AXI4-Stream RX<br/>(64-bit @ 322.26 MHz)"] --> M1["1. axi_eth_rx_parser<br/>(beat 12 抽出 price 與頻道/session 驗證)<br/>12 beats 收包 + 1 拍"]
    M1 --> M2["2. hw_trigger_cam<br/>(C1 並行比對 + C2 優先編碼)<br/>2 cycles"]
    M2 --> M3["3. hw_inline_risk_gate<br/>(G1 預扣額度 / Kill / Watchdog)<br/>1 cycle"]
    M3 --> M4["4. tx_template_patcher<br/>(P1 拆欄 + P2 增量 Checksum + TX)<br/>2 cycles 至首 TX beat"]
    M4 --> TX["AXI4-Stream TX<br/>(首 RX beat → 首 TX beat 共 18 cycles)"]
    M3 -.->|"DMA Audit"| AUDIT["HalAuditEvent 輸出埠"]
```

| RTL 模組檔名 | 實作微架構細節 | 實測管線延遲（322.26 MHz） |
| :--- | :--- | :--- |
| **`axi_eth_rx_parser.sv`** | 串流解析 Eth/IPv4/UDP/MoldUDP64/ITCH `'A'`；於 beat 5–7 驗證 UDP 埠與鎖存的 10-byte MoldUDP64 session 後才推進單調／連續水位，於 **beat 12**（`price` 位於 ITCH 末端）即輸出 `md_valid`（不等待 FCS）。 | 12 beats 串流抵達 + 1 cycle 暫存 |
| **`hw_trigger_cam.sv`** | 2 Bank × 16 條規則 FF 陣列；C1 單拍並行比對 16 條規則，C2 優先編碼最小命中槽並讀出規則參數；`one_shot` 命中同拍由 gate 回寫清零 `enabled`。 | 2 cycles |
| **`hw_inline_risk_gate.sv`** | G1 單拍檢查 `arm`、`!kill`、`!wd_tripped`、配額與樣板有效；放行即遞增 `consumed_qty`/`fired_count` 並輸出 `RULE_FIRED`，攔截則輸出 `RISK_BLOCKED`。 | 1 cycle |
| **`tx_template_patcher.sv`** | P1 讀樣板與計算欄位差量，P2 完成 RFC 1624 增量 TCP Checksum 並啟動 64-bit AXI4-Stream TX 輸出。 | 2 cycles 至首個 TX beat |
| **總計 Cut-Through 觸發延遲** | **首個 RX beat（SOP）抵達至首個 TX beat 離站（邏輯處理僅 6 cycles）** | **實測固定 18 cycles（~55.9 ns @ 322.26 MHz，遠低於 35 cycles 目標）** |

::: warning 目前 RTL 模擬範圍與限制（HAL-06）
- 單一封包最多觸發一筆委託（僅解析 `mold_count == 1` 之單一 ITCH AddOrder `'A'`）；
- Cut-Through 決策在 beat 12，不檢核 Ethernet FCS；
- TX MAC 假設永遠 ready（未實作 `m_axis_tready` 反壓）；
- 目前僅完成 Verilator lint（`-Wall` 0 警告）與 1M 封包週期精確聯合模擬，**尚未送入 FPGA 綜合器（Vivado/Quartus）做時序收斂**。
:::

---

## 下一步閱讀

至此我們已完成從系統總覽、多程序生命週期、內部二進位協定、12 大核心模組到 HAL/Verilator RTL 的完整架構規格。最後一章將提供落地的實作順序、嚴謹量測尺規與避坑準則：[Phase 0–6 學習路線、尺規與避坑指南](/roadmap/phases)。
