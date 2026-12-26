# 節點策略程序：可插拔策略與意圖環格式

本頁說明 `llts_node` 的策略程序如何載入使用者的 `StrategyConcept` 策略（RD 使用者驗證 **R2-5**），以及策略與 core 之間兩條 SHM Ring 的格式。程式碼在：

| 元件 | 檔案 |
| :--- | :--- |
| 轉譯層 `StrategyHost<S>`（無 SHM、無時鐘、無配置） | `include/llts/strategy/strategy_host.hpp` |
| 策略程序主迴圈 `run_hosted_strategy<S>()`、註冊表型別 | `include/llts/supervisor/strategy_process.hpp` |
| 內建註冊表（範例策略） | `apps/llts_node_strategies.hpp` |
| 節點 lockstep（回測 vs 節點路徑的確定性比對） | `include/llts/backtest/node_lockstep.hpp` |
| 範例程式 | `examples/node_vs_backtest.cpp` |
| 測試 | `tests/test_node_strategies.cpp` |

## 一、設計選擇：編譯期註冊表

過去 `apps/llts_node.cpp` 的 `run_strategy` 寫死兩個示範策略，回測過的策略無法放上多程序節點。現在每個策略槽位執行一個**編譯期註冊表**項目：

```cpp
// apps/llts_node_strategies.hpp
inline constexpr std::array kNodeStrategies{
    sup::demo_strategy("demo", "built-in demo ..."),                          // 原本的示範迴圈
    sup::hosted<examples::JoinTouchMarketMaker>("join_touch_mm", "..."),        // 預設建構
    sup::hosted<examples::EmaMomentumTaker, &make_ema_momentum>("ema_momentum", "..."),  // 自訂設定
    // ...
};
```

```sh
./build-release/llts_node strategies                       # 列出註冊表
./build-release/llts_node supervisor --strategy 0=join_touch_mm --strategy 1=ema_momentum --duration-ms 3000 --replay
```

- `sup::hosted<S, Make>()` 在編譯期實例化 `run_hosted_strategy<S>()`，註冊表只存名稱與函式指標。策略本身在自己的迴圈內被內聯，熱路徑上沒有虛擬呼叫，和 `TradingPipeline` 內一樣。
- 未指定的槽位跑 `demo`，也就是原本的示範策略，**程式碼與行為完全不變**；既有節點測試、混沌套件與黃金 hash 都不受影響。
- 槽位名稱由 supervisor 在 Stage 0 寫進 `NodeControl::strategy_name`（策略程序唯讀）。名稱不在註冊表內時 supervisor 直接以結束碼 1 拒絕啟動。
- `--strategy-rate [SID=]N[:BURST]` 限制每個策略每秒最多 N 筆新單與改單，各策略分開計算；撤單不計入，預設 0（不限）。不加 `SID=` 是所有策略的預設值，加上則只設定一個策略，可以重複使用。有設[帳戶或連線上限](/specs/core-modules#message-limits)時，各策略的總和必須放得進上限，否則拒絕啟動。設定以 `UPDATE_PARAM` 寫入 WAL，重播、快照與熱備接管用的是同一個值。沒有開啟[宿主排隊](/guide/strategy-dev#order-queue)的策略，超過時收到 `THROTTLED`；開啟的則等到有額度再送。
- `--max-loss-ticks N` 是每個策略的虧損上限：以 BBO 中價計算已實現加未實現損益，低於或等於 −N 就急停該策略並撤掉它的委託，預設 0（關閉）。設定以 `UPDATE_PARAM` 寫入 WAL。急停在策略重啟、core 重啟與熱備接管後都維持，[只有操作員能解除](/specs/core-modules#strategy-kill)。
- 不想改本 repo 的註冊表時，可用 `cmake -DLLTS_NODE_STRATEGIES_HEADER=/abs/path/my_registry.hpp` 換成自己的註冊表標頭（同樣定義 `llts::node_registry::kNodeStrategies`）。

**為什麼不用 runtime `dlopen`**：`StrategyConcept` 是樣板 concept，策略要被內聯進迴圈才有意義；`dlopen` 需要穩定的 C ABI 與虛擬介面，會把每個回呼變成間接呼叫，也要處理符號版本、載入失敗與熱替換時的狀態遷移。策略程序本來就能被單獨重啟（supervisor 會批撤該策略殘單再重拉），重新編譯 `llts_node` 換策略的成本很低。因此選擇編譯期註冊表，不實作 `dlopen`。

**為什麼不是單純的樣板參數**：把整個 `llts_node` 樣板化（`llts_node<MyStrategy>`）需要把 2,500 行的節點拆成函式庫，而且每種策略組合都要一個執行檔。註冊表讓同一個執行檔內含多個策略，以命令列選擇，各槽位仍是編譯期決定的型別。

## 二、元件與資料流

```mermaid
flowchart LR
    MD["md-gw<br/>capture::Market"] -->|"market ring (SPMC)<br/>MarketBook5Snapshot 256B"| H["策略程序<br/>StrategyHost&lt;S&gt; + S"]
    H -->|"intent ring (SPSC)<br/>OrderIntent 64B"| C["core<br/>capture::Decisions<br/>(風控 / STP / SOR / OMS)"]
    C -->|"fill ring (SPSC)<br/>ExecutionReport 64B"| H
    C -->|"order ring"| G["ord-gw ×2<br/>OUCH / FIX"]
    G -->|"exec ring"| C
```

`StrategyHost<S>` 是 `TradingPipeline` 對策略所做事情的節點版本：

| 方向 | 轉譯 |
| :--- | :--- |
| 行情 → 策略 | `MarketBook5Snapshot` → `md::TopOfBook` 或 `md::BookDepth<5>`（策略實作 `on_book_depth` 時） |
| 決策 → core | `DecisionBatch` → `OrderIntent`（寫入該策略的 intent ring） |
| 回報 → 策略 | 規範化 `ExecutionReport` → `exec::OuchOutboundDecoded` → `on_exec_report` |
| 本地拒絕 | `on_decision_rejected`（選用 hook，理由碼與管線相同） |
| 意圖已送出 | `on_order_state`（選用 hook，每個 `NEW`／`REPLACE`／`CANCEL` 一次；策略被隔離靜音後不再通知） |

策略程序迴圈（`run_hosted_strategy`）每一圈：先排空 fill ring（決策前一定已看到所有已送達的回報），再依發布順序處理每一筆新行情（**不合併**，與回測每個封包呼叫一次相同），最後是選用的計時器。行情帶 `FLAG_STALE`、出口閘門未開（`sup::exit_gate_open()`，即未 `ARMED`）或節點 quiesce 時只更新本地簿，不呼叫策略。讀到 20 筆行情後回報 READY（與示範策略相同）。節點 `ARMED` 後，迴圈與示範策略一樣在熱路徑 `AllocationGuard` 下執行，策略在熱路徑配置記憶體會讓程序中止（`hot_allocs` 必須為 0）。

策略開啟[宿主排隊](../guide/strategy-dev.md#order-queue)時，迴圈多兩個步驟（其他策略不編譯這段程式）：

- **每圈開頭**先看條件有沒有改變（`io.era`）。未 `ARMED`、重新 `ARMED`、交易所連線中斷、此策略被 core 停止時，清空等待中的新單與改單；等待中的撤單保留。core 重啟或 HA 接手時，另外對所有還沒收到回應的動作補送撤單：舊 core 可能讀走了意圖卻沒寫進 WAL，新 core 不認得的單會回拒絕，策略端才能釋放。
- **每圈最後**才放行等待中的動作，讓策略先看到所有新回報與新行情。行情帶 `FLAG_STALE` 時只放行撤單。每圈最多 8 個。

佇列只存在策略程序內，不寫入 WAL、capture 或共享記憶體；策略程序重啟時，等待中的動作就消失，core 從未見過它們。

## 三、意圖環（intent ring）格式 {#intent-ring}

每個策略槽位一條 SPSC ring（`/l<tag>_in<sid>`，4,096 個 64B slot），策略程序是唯一 producer、core 是唯一 consumer。每個 slot 是一筆 `protocol::OrderIntent`（`schema/canonical_events.yaml`，`SCHEMA_HASH` 未變）：

| 欄位 | 位移 | NEW | CANCEL | 說明 |
| :--- | ---: | :--- | :--- | :--- |
| `header.seq` | 0 | 觸發的行情發布序號 | 同左 | md-gw 的 fenced publication id；ord-gw 以此量測 T2T |
| `header.ts_ns` | 8 | 觸發行情的 md-gw 時間 | 同左 | 計時器觸發時為計時器時間；ord-gw 以此判斷[訂單年齡](/specs/core-modules#order-age)，沒填（0）的新單與改單不會送出 |
| `header.type` / `schema_ver` / `slot_count` | 16 / 22 / 23 | `ORDER_INTENT` / 目前版本 / 1 | 同左 | core 會驗證 |
| `header.src_id` | 20 | 0 | 0 | 策略不選 venue；core 的 SOR 決定後覆寫 |
| `client_order_id` | 24 | 新 ClOrdID | 要撤的 ClOrdID | ID 由 `sup::strategy_order_ids()` 產生，編入 `boot_epoch`、程序世代與槽位（IPC-04，與示範策略相同） |
| `orig_client_order_id` | 32 | 0 | 要撤的 ClOrdID | |
| `price_ticks` | 40 | 限價（> 0） | 原委託價（僅供參考） | 定點整數 tick |
| `qty` | 48 | 數量（> 0） | 0 | |
| `instrument_id` | 56 | 商品 | 商品 | |
| `side` | 60 | `BUY`=1 / `SELL`=2 | 原委託方向 | |
| `action` | 61 | `NEW`=1 | `CANCEL`=2 | `REPLACE`=3：原生改單，`client_order_id` = 新 ID、`orig_client_order_id` = 原單、`qty` = 新總量（組 C 決議 2） |
| `tif` | 62 | `exec::OuchTif` 數值 | 原委託 TIF | `DAY`=0、`IOC`=1、`FOK`=2、`GTC`=3 與 `protocol::TimeInForce` 相同；`POST_ONLY`=4 在 OUCH venue 原樣送出 |
| `strategy_id` | 63 | 槽位編號 | 槽位編號 | core 以此做策略隔離與子帳本 |

規則：

- **背壓**：ring 滿時 `try_push` 失敗，`StrategyHost` 不重試、不阻塞，對該決策回 `on_decision_rejected(THROTTLED)`；ClOrdID 仍被消耗（與管線在本地拒絕時一樣）。
- **崩潰**：策略程序崩潰時 supervisor 通知 core 批撤該槽位的委託，並遞增 ring 的 `producer_epoch`；寫到一半的 slot 不會被讀到。重啟後的策略程序從空的委託表開始，第一次進入可交易狀態且沒有在場單時，以 core 發布的 `core_strategy_position[sid]` 作為起始 `net_pos`。
- **core 端處理**：`FairIntentScheduler` 以 deficit round robin 輪流讀各槽位（每輪每槽最多 4 筆），每筆連同來源 ring、venue 健康與准入決策一起寫入 WAL（`STRATEGY_INPUT`），可被 `llts_node replay` 重算。

**fill ring**（`/l<tag>_fl<sid>`，8,192 slot，core → 策略）每個 slot 是一筆 `protocol::ExecutionReport`，只含該槽位擁有的委託。`exec_type` 對應：`NEW_ACK` → `ACCEPTED`；`PARTIAL_FILL` / `FILL` → `EXECUTED`（方向由 `StrategyHost` 的委託表補上，規範化回報不帶方向）；`CANCELED` / `EXPIRED` → `CANCELED`；`REJECTED` → `REJECTED 'O'`（`reject_reason` 為 0 代表 SOR 找不到可用 venue，轉成 `NO_ROUTE`）；新單、改單因 core 的速率限制被拒（`THROTTLED`）時，`last_price_ticks` 帶可以重試的時間（ns），[宿主排隊](/guide/strategy-dev#order-queue)據此重送，其他拒絕一律為 0；`CANCEL_REJECTED` → `REJECTED 'X'`；`exec_id` 不為 0 時是改單被拒（`exec_id` = 後繼 ID）→ `REJECTED 'U'`。core 自己發的撤單被拒時若策略的改單正在途中，宿主不轉送，改單仍算在途；`REPLACED`（以原單為鍵、`exec_id` 為新 ID）→ `REPLACED{orig → 新 ID}`；新 ID 的回報若比 `REPLACED` 先到，宿主會先補一筆 `REPLACED`。

## 四、回測與節點的差異

組 C 決議 1 之後，`TradingPipeline` 本身就跑同一個 `StrategyHost` 與 `core::TradingCore`，策略收到的契約完全相同：`net_pos` 是自己成交的淨部位；`NEW` 送出後呼叫 `on_order_submitted`；`NEW` / `REPLACE` 即使被本地拒絕也消耗一個 ClOrdID；對在途異動中的委託再送 `CANCEL` / `REPLACE` 回 `THROTTLED`，對未知委託回 `UNKNOWN_ORDER`。以下是剩下**不同**的地方（都來自部署環境，而非程式碼分支）：

| 項目 | 回測（`TradingPipeline`） | 節點（`StrategyHost` + core） |
| :--- | :--- | :--- |
| `MARKET` | 兩邊相同（同一個 `StrategyHost`）：轉成**有保護的限價單**：IOC（或 FOK）價格 = 最後一筆快照對側最差可見檔位 ±`market_protection_ticks`；沒有對側檔位時本地拒絕 `INVALID_PRICE`。`on_order_submitted` 的價格仍是 BBO 中價 |
| 前置風控 | 兩邊是同一個 `core::TradingCore`：拒絕皆以 `REJECTED 'O'` 回報**非同步**送回。管線的帳戶上限實質關閉（±`INT64_MAX/4`） | 同左，另有節點帳戶上限與跨策略 STP |
| 非可成交的 IOC | 送到 venue，venue 回 `CANCELED` | core 的 SOR 找不到可成交 venue，直接 `REJECTED`（`NO_ROUTE`） |
| `TopOfBook` 的筆數 | `bid_order_count` / `ask_order_count` 有值 | 快照不帶筆數，固定為 0 |
| 計時器 | `Backtester::run_until` + `submit_decisions` 由測試驅動 | 策略實作 `on_timer(tob, net_pos, now, out)`（`HasTimerHook`）時，節點每 `HostConfig::timer_interval_ns`（預設 1 ms）呼叫一次；簿失效期間傳入空簿 |
| 單筆數量上限 | `PipelineConfig::risk` | 節點 core 預設每槽位 `max_order_qty = 10`、部位 ±200、帳戶 ±300（`capture::Decisions`）；註冊表內的範例設定都讓單筆不超過 10 |

## 五、一致性驗證

`run_node_lockstep()`（`include/llts/backtest/node_lockstep.hpp`）把節點的四段程式碼——md-gw 的 `capture::Market`、策略程序的 `StrategyHost<S>`、core 的 `capture::Decisions`、ord-gw 的 `OuchVenueAdapter`——以程序內佇列取代 SHM ring，接上與 `run_closed_loop_reference()` 相同的外生委託帶與 `ExchangeSimulator`，並以相同規則 lockstep 執行。所有策略（含原生 REPLACE 與 MARKET），成交紀錄（時間、ClOrdID、價、量、方向、主被動）與最終部位必須與回測逐筆相同。

`./build-release/node_vs_backtest`（6 萬步合成行情，種子 `0xD50001`）：

| 策略（`examples/strategies`，未修改） | 回測成交 / 部位 | 節點路徑成交 / 部位 | 結果 |
| :--- | :--- | :--- | :--- |
| `EmaMomentumTaker` | 873 / −10 | 873 / −10 | 逐筆相同 |
| `DepthImbalanceTaker`（含 247 筆 MARKET → 保護限價） | 656 / −10 | 656 / −10 | 逐筆相同 |
| `TwapSlicer` | 7 / +60 | 7 / +60 | 逐筆相同 |
| `ImbalanceTaker`（`default_tif = IOC`） | 496 / +40 | 496 / +40 | 逐筆相同（測試內） |
| `JoinTouchMarketMaker`（2,607 次原生 REPLACE） | 3,635 / −10 | 3,635 / −10 | 逐筆相同（組 C 決議 2 前以先撤後下模擬為 3,619 / −18） |

`tests/test_node_strategies.cpp` 另外驗證轉譯契約（原生改單、市價保護、ring 滿、各種拒絕）與真實多程序節點：兩個槽位分別跑 `join_touch_mm` 與 `depth_imbalance`，經 core 風控、跨策略 STP、SOR 與兩個 venue 成交後靜止，`core_position` 等於兩個 venue 的淨成交，且 `llts_node replay` 對該次 capture 判定 `OK`。

`tests/test_queued_strategy.cpp` 在真實多程序節點上以 `--strategy-rate 300:4` 跑兩個 `queued_touch_mm`，再依序殺掉主 core、讓交易所斷線、殺掉 gateway、殺掉策略程序。前三種故障都等到兩個策略確實有委託在等才注入：測試以 `SIGSTOP` 停住策略，只採用「公布數字之後還沒開始下一圈」的時機，所以故障當下有幾筆在等是確定的，恢復執行後必須至少清掉這麼多。180 秒內等不到這種時機就算失敗，不會略過。每次故障後也確認恢復交易、佇列繼續運作；最後核對沒有鎖定前決定的委託在解鎖後送出、沒有重複委託、部位與交易所一致，而且 capture 重播判定 OK。

開啟[宿主排隊](/guide/strategy-dev#order-queue)的策略會多發布四個計數（`ProcSlot::stat[4..7]`）：進入等待、等待後送出、因異常清空、被 core 退回。

另外公布**現在有幾筆新單與改單在等**（`ProcSlot::orders_waiting`）{#orders-waiting}，`llts_node ctl <tag> status` 會顯示在策略那一行：

```text
  slot  8 strategy       pid=4629    state=2 restarts=0 gen=1 orders_waiting=2
```

- 只由策略程序自己寫入，和其他統計一樣每 1 ms 一次，下單路徑上沒有多做事；所以數字最多可能舊 1 ms。
- 程序重啟時先歸零，不會留下前一個程序的數字；程序不在 `READY` 時 `status` 不顯示。
- `ProcSlot::orders_waiting_ns` 是統計那一圈的心跳時間。它等於同一個 slot 的 `heartbeat_ns` 時，策略還沒開始下一圈，數字仍然準確。

## 六、加入自己的策略

1. 先在回測驗證（[策略開發者指南](/guide/strategy-dev)）。
2. 在 `apps/llts_node_strategies.hpp`（或自己的註冊表標頭）加入一行 `sup::hosted<MyStrategy>("my_strategy", "說明")`；需要設定時寫一個 `MyStrategy make_my_strategy() noexcept` 並用 `sup::hosted<MyStrategy, &make_my_strategy>`。
3. 用 `run_node_lockstep(rec, MyStrategy{...}, cfg)` 與 `run_closed_loop_reference` 比對；有差異時對照第四節的轉譯差異。
4. 重新建置 `llts_node`，以 `--strategy <sid>=my_strategy` 啟動，`--replay` 檢查 core 決策可重播。

## 七、一個程序跑多個策略（`StrategyGroup`，組 C 決議 2） {#group}

`StrategyGroup<A, B>` 以 tuple 持有多個策略，`GroupHost` 以 fold expression 靜態派發，並量測**每次回呼**的耗時：

```cpp
// apps/llts_node_strategies.hpp
using MomentumPair = strategy::StrategyGroup<EmaMomentumTaker, DepthImbalanceTaker>;
inline MomentumPair make_momentum_pair() noexcept { return MomentumPair{make_ema_momentum(), make_depth_imbalance()}; }
sup::hosted_group<MomentumPair, &make_momentum_pair>("momentum_pair", "...");
```

- 以 `--strategy 0=momentum_pair` 啟動。程序槽位 p 的成員 i 使用 `sid = p + i·kNumStrategies`（槽位 0 → sid 0、2；槽位 1 → sid 1、3），各自有 core 子帳本、風控限額、`core_strategy_position[sid]` 與 ClOrdID 空間；所有成員共用槽位的 intent / fill ring（core 以 `sid % 2` 檢查 ring 歸屬，冒用者計入 `foreign_intents`）。
- **Watchdog**：節點用 `kNodeGroupWatchdog{budget = 5 ms, max_overruns = 5}`。某成員連續超時達上限即被靜音，並對其在途單送出撤單；其他成員繼續交易。程序崩潰時 `STRATEGY_FAULTED` 展開到該程序全部 sid。
- 回測同樣可用：`TradingPipeline<…, StrategyGroup<A, B>, …>`，`PipelineConfig::watchdog` 設定預算；成員 i 的 sid 為 `strategy_id + i`，`submit_decisions<I>()` 對指定成員送決策。
- 驗證：`tests/test_node_strategies.cpp` 的 `node_runs_a_strategy_group_in_one_process`（真實多程序節點）與 `tests/test_group_c_core.cpp`（路由、watchdog、管線群組）。

## 八、限制

- 一個策略槽位只服務一個商品（`sup::kInstrument`）；多腿協調者（`PairsSpread`、`CrossVenueArb`）不在本項範圍。
- 節點固定兩個策略程序槽位（`sup::kNumStrategies = 2`），每個程序最多承載 `kMaxGroupMembers = 2` 個策略（見下節），core 共 4 個策略 sid。
