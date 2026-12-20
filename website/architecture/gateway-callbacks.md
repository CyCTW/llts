# 訂單閘道的送單與回報執行緒

外部 SDK 可以自行決定在哪條執行緒回呼，甚至可能等回呼完成才讓 `send()` 返回。LLTS 在連線建立時交給 SDK 一個可複製的 `Callback`。回呼只將資料複製到該連線的有界佇列，隨即返回。送單執行緒稍後按序讀出，在原有迴圈內處理回報。

## 在節點切換模式

```bash
# 預設模式，收送都在原本的 ord-gw 迴圈
./build-release/llts_node supervisor --duration-ms 5000

# OUCH 和 FIX 兩個 ord-gw 各增加一條接收執行緒
./build-release/llts_node supervisor --duration-ms 5000 --split-gateway-rx
```

節點用 SHM 模擬交易所，用獨立收件執行緒模擬框架的回呼。接真實 SDK 時，直接在框架既定的回呼內呼叫 `on_bytes()` 或 `on_report()`，不必再建立接收執行緒，也不需要框架把回呼排回送單執行緒。

## 誰可以改哪些狀態

| 執行位置 | 唯一寫入者負責的狀態 | 跨界交付 |
| --- | --- | --- |
| SDK 回呼或模擬收件執行緒 | 每次回呼取得的佇列槽位，模擬收件端另持有自己的預讀游標 | 複製 SDK 緩衝區或自含資料的回報，發布後才返回 |
| 每個 `ord-gw` 的送單執行緒 | 訂單檢視、出口閘門判斷、解析器、登入和心跳、FIX 序號與重傳、傳輸寫端 | 外部回報、本地拒單、對帳快照與結束標記，全部由此執行緒寫入該 venue 的 `ex` SPSC |
| `core` | 帳戶風控、OMS、部位、策略通知、跨來源處理順序 | 每個 venue 的 `orq` 和共用的 Journal Tap 都由 core 單獨寫入 |
| `journald` | 分段檔與紀錄序號 | 依 Journal Tap 的 FIFO 順序附加紀錄 |

FIX 收到 TestRequest 或發現缺號，可能當場送出 Heartbeat 或 ResendRequest。把 `on_bytes()` 的**解析工作**留給送單執行緒，可讓這些管理訊息與應用程式送單共用一組序號、一個 writer 和一個傳輸寫端。SDK 回呼不可直接呼叫 `FixSession::on_bytes()`、修改訂單檢視，或寫入 `ex`。

### 回報早於送單返回

```mermaid
sequenceDiagram
    participant C as core
    participant G as ord-gw 送單執行緒
    participant R as 框架回呼執行緒
    C->>C: 預扣曝險並將委託排入 Journal Tap
    C->>G: orq 委託
    G->>G: 登記 PENDING_NEW，呼叫 send
    R->>R: 複製 ACK 或拒單，發布到該連線佇列
    Note over G,R: 回呼已返回，send 仍可能尚未返回
    G->>G: send 返回，下一輪取出回報並更新檢視
    G->>C: ex 標準化回報
    C->>C: 先排入 Journal Tap，再套用至 OMS 與部位
```

同一筆委託的 WAL 入列先於出站，回報入列先於 core 套用。這是事件順序保證，磁碟同步仍沿用既有的 Journal 模式。每一輪 `ord-gw` 最多處理 64 筆收件，再處理最多 64 個送單或控制動作。回呼在批次中抵達時，後續本地拒單可能先佔到 `ex` 的位置。對帳快照反映送單執行緒當下已套用的狀態，快照內不插播回呼。跨 venue 由 core 實際取件順序決定，不能用回呼時間戳推回全域先後。

## 接入外部框架

`include/llts/exec/gateway_inbox.hpp` 提供每條連線獨立的 `GatewayInbox<Message, Capacity>`。預設 256 格，在建立時配置完成。把 `callback()` 的結果按值捕獲。一個回呼可以用於多個 SDK 執行緒，接收端固定只有一位消費者。

```cpp
// SDK 已提供標準化回報。以下 sdk 與 forward_to_core 由整合端提供。
llts::exec::GatewayInbox<> reports;
auto cb = reports.callback();
sdk.on_report([cb](const llts::protocol::ExecutionReport& r) {
    return cb.on_report(r);
});
sdk.on_disconnect([cb] { cb.on_disconnect(); });

// 僅在 gateway 的送單迴圈執行。下游滿時保留目前槽位，下一輪重試。
while (const auto* r = reports.front()) {
    if (!forward_to_core(*r)) break;
    reports.consume();
}
```

若 SDK 給的是暫借的位元組，使用 `GatewayInbox<GatewayFrame>` 和 `cb.on_bytes(data, len)`。單次接受 1–2048 bytes，拆包與黏包交由原有串流解析器處理。自訂 `Message` 必須能逐位元複製，且不能含有指向 SDK 暫存區的借用指標。

佇列採多生產者、單消費者（MPSC）。每次成功取得槽位的原子操作決定順序，資料寫完才用 release 發布，消費者以 acquire 讀取。先取得槽位的回呼若尚未寫完，後面的資料會等它，消費者不跳號。多條執行緒同時回呼時，這個順序無法推斷交易所原始順序。對同一條 TCP 位元組串流，整合層需沿用來源分段順序。若 SDK 交付的是無序分段，應先依來源序號重組。不同連線各用一個 inbox。

### 單程序 TradingPipeline

`include/llts/exec/callback_transport.hpp` 的 `CallbackTransport` 會把既有的行情與送單介面接到 `TradingPipeline`。SDK 的收件只經過回呼，底層物件須提供 `poll_md()` 和 `send_order_wire()`。

```cpp
llts::exec::CallbackTransport wire(sdk_transport);
auto cb = wire.callback();
sdk.on_bytes([cb](const uint8_t* data, std::size_t len) {
    return cb.on_bytes(data, len);
});
sdk.on_disconnect([cb] { cb.on_disconnect(); });
llts::core::TradingPipeline pipeline(clock, strategy, wire, config);
```

送單執行緒持續呼叫 `pipeline.poll_once(record_ingress)`。原本的 hook 在解析前記錄實際取件順序，保留行情與回報可重播的順序。管線先登記新單或預留改單所需的最壞曝險，待後續輪詢套用回報。收到部分成交、改單確認或撤改拒絕時，由同一個 OMS 更新剩餘量和保留額度。原生 OUCH 改單屬於這條管線。多程序節點沿用 `MultiStrategyCore` 的新單與撤單能力，未新增 FIX 改單或改動標準事件格式。

## 滿佇列、斷線和關閉

| 狀況 | 行為與處置 |
| --- | --- |
| `on_bytes` 或 `on_report` 滿載 | 立即回傳 `FULL` 並將連線封為 `QUEUE_OVERFLOW`。這筆未入列，後續回呼回傳 `STOPPED`。即使 SDK 忽略結果，擁有者仍能從 `state()` 看到缺口。 |
| 空資料、空指標或超長分段 | 回傳 `INVALID`，封為 `INVALID_FRAME`，不截斷資料。 |
| 可重讀的 SHM 來源滿載 | `try_bytes` 回傳 `FULL` 後保留同一筆，稍後重試。收件端只執行 `peek_at` 預讀，送單端處理 FIX 前、處理 OUCH 後才分別提交讀取位置。前者沿用 FIX 重傳，後者沿用至少一次投遞與成交去重。 |
| 斷線或送單結果不明 | `on_disconnect()` 封為 `DISCONNECTED`。單程序包裝器在底層送單回傳失敗時也會封鎖。已在途的委託可能成交，須保留曝險、處理已接收回報並對帳。新單、撤改被交易所明確拒絕時則依對應回報更新 OMS。 |
| 主動關閉 | `close()` 封為 `CLOSED`，首次封鎖的原因保持不變。消費端仍可讀取已受理的資料。 |

整合端應在每次送單前檢查連線狀態。發現封鎖後，停止新送單，解除 SDK 的回呼註冊，繼續處理已受理的資料直到 `drained()`（注意：`drained()` 僅在連線已封鎖且佇列清空時才回傳 `true`；連線開啟期間應以輪詢回傳量判斷是否暫時無資料）。暫時的 `front() == nullptr` 可能表示回呼仍在複製。舊回呼即使晚於擁有者解構才抵達，也只持有已封鎖的舊佇列。重連時建立新的 inbox 與解析狀態，完成補包和對帳再開放交易。單程序包裝器不會自動替 SDK 重新登入或對帳。

節點在分離模式下發現已登入的 session 中斷，會停止出單、處理已受理的前綴，結束收件執行緒，再交由 supervisor 依現有流程重啟與對帳。全節點的定時停止會關閉並 join 收件執行緒，仍可能有在途委託或尚未寫入磁碟的事件。需要核對最終部位時，應先進入 `quiesce` 並確認委託已收斂。

## 驗證

```bash
cmake -S . -B build-tsan -G Ninja -DCMAKE_BUILD_TYPE=TSan
cmake --build build-tsan --target test_gateway_callbacks test_gateway_node
ctest --test-dir build-tsan -R 'test_gateway_' --output-on-failure
```

`test_gateway_callbacks` 讓 SDK 在回呼完成後才返回送單結果，驗證新單與撤改拒絕、在途成交、改單確認、滿載、斷線、關閉、多生產者競爭與單程序重播。`test_gateway_node` 啟動實際程序，再掃描分段 Journal，檢查兩個 venue 的 ACK、委託與回報的先後及紀錄序號。
