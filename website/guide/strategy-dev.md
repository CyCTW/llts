# 策略開發者指南：撰寫、回測與驗證策略

本頁寫給**使用** LLTS 的交易系統 RD：如何寫一個策略、怎麼接上回測器與模擬撮合、哪些行為由框架負責、哪些要策略自己處理。內容依目前程式碼整理（`include/llts/strategy/`、`include/llts/core/trading_pipeline.hpp`、`include/llts/backtest/`），範例在 `examples/strategies/`，對應測試是 `tests/test_rd_strategies.cpp`。框架在使用者驗證中發現的問題與修正，見 [RD 使用者驗證紀錄](/guide/rd-user-validation)。

::: tip 先看範例
| 需求 | 範例 | 重點 |
| :--- | :--- | :--- |
| 被動做市 | `examples/strategies/join_touch_mm.hpp` | 雙邊 POST_ONLY 報價、庫存傾斜與硬上限、頻繁改單 |
| 被動做市，報價可排隊 | `examples/strategies/queued_touch_mm.hpp` | 開啟[宿主排隊](#order-queue)：前一筆改單還在途或速率用完時，新報價先等，只送最新的一筆；價差過窄時立刻撤單 |
| 趨勢／動量 | `examples/strategies/ema_momentum_taker.hpp` | IOC 進場、DAY 被動停利、IOC 停損，混用 TIF |
| 風控觸發 | `examples/strategies/risk_guarded.hpp` | 回撤急停 + 全撤、部位上限、本地自成交防範 |
| 配對交易 | `examples/strategies/pairs_spread.hpp` | 兩個商品、價差均值回歸、跨腿對沖 |
| 雙 venue 套利 | `examples/strategies/cross_venue_arb.hpp` | 同商品兩個 venue、領先／落後套利 |
| 執行演算法（TWAP 拆單） | `examples/strategies/twap_slicer.hpp` | 分片被動掛單、逾時 IOC 改單、到期市價掃單、`run_until` 定時驅動 |
| 五檔深度失衡 | `examples/strategies/depth_imbalance_taker.hpp` | 選用 `on_book_depth` 讀 Top-5 深度與掃檔 VWAP、扣除自身掛單防回音 |

`./build-release/rd_strategy_lab` 會把四個單腿策略在三種延遲 × 兩種 venue 下各跑一次並印出結果。
:::

---

## 一、最小策略骨架

策略是一個**不需要虛擬函式**的類別，滿足 `strategy::StrategyConcept`（`include/llts/strategy/market_maker_mvp.hpp`）。四個回呼都必須是 `noexcept`：

```cpp
#include "llts/strategy/market_maker_mvp.hpp"
#include "llts/strategy/own_order_book.hpp"

class MyStrategy {
public:
    void reset() noexcept { orders_.reset(); }

    // 每個完整封包（FLAG_END_OF_PACKET）之後呼叫一次。out 已清空，最多放 2 筆決策。
    void on_book_update(const llts::md::TopOfBook& tob, int64_t net_pos, uint64_t now_ns,
                        llts::strategy::DecisionBatch& out) noexcept;

    // NEW 通過本地風控且已寫入傳輸層之後呼叫（REPLACE 不會呼叫，見下表）。
    void on_order_submitted(llts::protocol::Side side, uint64_t clord_id, int64_t px, uint32_t qty) noexcept {
        (void)orders_.on_order_submitted(side, clord_id, px, qty);
    }

    // 交易所的每一筆 OUCH 回報（ACCEPTED / EXECUTED / CANCELED / REPLACED / REJECTED）。
    void on_exec_report(const llts::exec::OuchOutboundDecoded& rpt) noexcept {
        llts::strategy::OwnFill fill{};
        if (orders_.on_exec_report(rpt, &fill)) { /* fill.side / fill.qty / fill.price_ticks */ }
    }

    // 選用，但用 OwnOrderBook 就一定要有：每個動作送出時呼叫。委託簿靠它知道哪些改單、撤單在途。
    void on_order_state(const llts::strategy::OrderStateEvent& e) noexcept { orders_.on_order_state(e); }

    // 選用：決策被策略宿主在本地拒絕（THROTTLED、UNKNOWN_ORDER、INVALID_QTY、市價單無對側價 INVALID_PRICE、
    // 出口封鎖 TRADING_LOCKED）時呼叫。core 的風控拒絕改以 REJECTED 回報非同步送回（組 C 決議 1）。
    // 委託簿只相信真的送出去的動作，所以這裡沒有東西要還原。
    void on_decision_rejected(const llts::strategy::StrategyDecision& d,
                              llts::protocol::RejectReason why) noexcept;

private:
    llts::strategy::OwnOrderBook<> orders_{};
};
static_assert(llts::strategy::StrategyConcept<MyStrategy>);
static_assert(llts::strategy::HasOrderStateHook<MyStrategy>);  // 簽名寫錯時在這裡就會發現
```

策略必須可複製（`Backtester::reset` 以 prototype 複製出新策略；`TradingPipeline::dry_run` 在副本上計算決策），所以不要在策略內放不可複製的成員或指向外部可變狀態的裸指標。轉發型的代理策略（例如多腿回測的 `LegStrategy`）不能搭配 `dry_run`，因為副本仍會呼叫到真正的協調者。

## 二、回呼與決策的語意

| 項目 | 實際行為 | 策略要注意的事 |
| :--- | :--- | :--- |
| `on_book_update` 的時機 | 每個 MoldUDP64 封包套用完畢、且最後一則訊息帶 `FLAG_END_OF_PACKET` 時呼叫一次 | 不是每則 ITCH 訊息都呼叫；沒有計時器回呼，沒有行情就不會被叫醒（可用 `Backtester::run_until` + `submit_decisions` 驅動定時分片） |
| `on_book_depth`（選用） | 策略實作 `on_book_depth(const md::BookDepth<5>&, net_pos, now_ns, out)`（滿足 `HasBookDepthHook`）時，管線改傳 Top-5 深度（含 `tob`、`depth_imbalance_bps()`、`sweep_vwap_ticks()`） | 不實作的策略零成本（不呼叫 `extract_top_levels`）；五檔量同樣**包含自己的掛單**，計算失衡時請用 `OwnOrderBook` 扣除 |
| `TopOfBook` 的內容 | 最佳一檔的價、量、筆數；**包含自己的掛單**（我方委託也會出現在 ITCH） | 「改善一檔」的策略會看到自己就是最佳價，要用 `OwnOrderBook` 判斷最佳價是否只有自己（`at(side, px, leg::kResting)`），否則會一路追自己的報價 |
| `net_pos` | OMS 已成交的淨部位，**不含**在途委託 | 硬上限要自己加上 `total(side, leg::kMayTrade).qty`，否則掛單成交後會超過 |
| `DecisionBatch` | 固定容量 2（`items[2]`），多推會被丟掉 | 一次最多兩個動作；需要更多動作時分多個 tick 或用 `submit_decisions` |
| `NEW_ORDER` | 產生 ClOrdID → 送入 core → `on_order_submitted` | core 風控拒絕會以 `REJECTED 'O'` 回報**非同步**送回（與節點相同）；只有宿主本地拒絕才走 `on_decision_rejected` |
| `REPLACE_ORDER` | 原生改單：產生新 ClOrdID，`qty` 為新總量；**不呼叫** `on_order_submitted` | 新 ID 只能從 `REPLACED` 回報得知（`OwnOrderBook` 會處理）；core 預設非原子預扣（最壞同時計入舊單與新單剩餘量，`PipelineConfig::atomic_replace = true` 改為只計差額） |
| `on_order_state`（選用） | 策略實作 `on_order_state(const strategy::OrderStateEvent&)`（滿足 `HasOrderStateHook`，`strategy/order_state.hpp`）時，宿主每送出一個 `NEW`／`REPLACE`／`CANCEL` 就通知一次（`phase = SENT`），`NEW` 的通知緊接在 `on_order_submitted` 之後。[宿主排隊](#order-queue)時另有 `QUEUED`、`SUPERSEDED`、`DROPPED` | 改單的後繼 ID、目標價與目標總量、市價單轉換後的實際限價，只有這裡拿得到。被拒絕的決策，以及 core 自己發的撤單（批撤、急停）不會通知；`SENT` 只代表已交給 core，仍可能收到 `REJECTED`。轉發回呼的包裝策略要一併轉發，並以 `requires HasOrderStateHook<Inner>` 限制（包裝器自己不用這個回呼時），否則內層收不到或白付成本 |
| `on_market_down`（選用） | 策略實作 `on_market_down(now_ns, out)`（滿足 `HasMarketDownHook`）時，簿一失效就通知一次：漏封包、[行情重新開始](/specs/core-modules#feed-restart)、停滯、中斷，或策略與 `md-gw` [自己被暫停過](/specs/core-modules#pause) | 簿重建完成前不會有 `on_book_update`。這時可以撤單；新單與改單會被 core 拒絕。簿失效期間 `on_timer` 收到的是空簿。只在節點中呼叫 |
| `on_timer`（選用） | 策略實作 `on_timer(tob, net_pos, now_ns, out)`（滿足 `HasTimerHook`）時，節點每 `HostConfig::timer_interval_ns` 呼叫一次 | 簿失效期間（漏封包、行情重新開始、停滯、中斷、策略或 `md-gw` 被暫停過，或 `md-gw` 當掉、停住）收到的是**空簿**：`tob.has_both()` 為 false，不會有舊價位。用到價位之前先檢查；簿重建後自動恢復 |
| 在途異動 | 每張單同時只允許一個 CANCEL 或 REPLACE 在途；第二個回傳 `THROTTLED`，不送封包。想改成先等待再送出，見[宿主排隊](#order-queue) | 送之前先看 `OwnOrderView::changing()`；`OwnOrderBook` 由 `on_order_state` 與回報得知在途狀態，不必自己標記或清除 |
| `EXECUTED` 回報 | 只有 ClOrdID、量、價、剩餘量，**沒有買賣方向** | 方向要用自己的委託表查（`OwnOrderBook::on_exec_report` 回傳 `OwnFill.side`） |
| `REJECTED` 回報 | `orig_msg_type` 是 `'O'`（新單）、`'X'`（撤單）、`'U'`（改單） | 新單被拒才代表委託結束；改撤單被拒時原委託仍在 |

### 自有委託簿 `OwnOrderBook` {#own-order-book}

`strategy::OwnOrderBook<MaxOrders = 256>`（`include/llts/strategy/own_order_book.hpp`）把策略自己的委託依「價位 × 狀態」整理好。策略自己持有它，並把上面三個回呼原封不動轉進去；它不改變任何送單行為，也不配置記憶體。

改單途中，一張單會同時牽涉兩個以上的價位，每個價位上的那一部分稱為一條腿（leg），各有一個狀態：

| 狀態（`leg::`） | 意思 |
| :--- | :--- |
| `kNewFlying` | 新單已送出，還沒有回應 |
| `kWorking` | 掛在交易所，沒有變更在途 |
| `kLeavingFlying` | 在目前的價位；撤單或改單已送出 |
| `kArrivingFlying` | 已送出的改單的目標價 |
| `kNewQueued`、`kLeavingQueued`、`kArrivingQueued`、`kTransitFlying` | 動作還在宿主等待（`kTransitFlying` 是在途改單的目標價，之後還有一筆改單在等）。只有開啟[宿主排隊](#order-queue)才會出現 |

**每個查詢都必須寫明要算哪些狀態**，沒有預設值，少寫就不能編譯。常用的組合：

| 遮罩 | 包含 | 用途 |
| :--- | :--- | :--- |
| `kResting` | 市場上看得到的量 | 從行情扣掉自己的掛單 |
| `kMayTrade` | 最壞情況可能成交的量；改單途中，舊價與新價都算 | 部位上限 |
| `kTarget` | 所有變更都成功後的樣子 | 判斷報價是否已經在想要的價位 |
| `kCurrent` | 每張單剛好一次，在目前的價位 | 逐張處理，例如全部撤單 |

```cpp
using namespace llts::strategy;
const LevelQty mine = orders_.at(Side::BUY, tob.bid_price, leg::kResting);  // 最佳買價上有多少是自己的
const bool alone = mine.qty == tob.bid_qty;
const int64_t worst = net_pos + orders_.total(Side::BUY, leg::kMayTrade).qty;  // 全部成交後的部位

if (const OwnOrderView* o = orders_.first(Side::BUY, leg::kAll); o != nullptr && !o->changing()) {
    // 沒有變更在途，可以改單或撤單
}
```

| 函式 | 回答的問題 |
| :--- | :--- |
| `at(side, px, mask)`、`split_at(side, px)` | 這個價位有多少量、幾張單；後者依八種狀態分開列出 |
| `best(side, mask)`、`top(side, mask, span)` | 最佳價，以及由最佳價往外的前幾檔 |
| `total(side, mask)` | 整邊的合計（固定時間） |
| `find(id)`、`first(side, mask)`、`for_each_order(side, mask, fn)` | 依目前的 ID、依價位與先後順序找委託 |
| `can_add(batched)` | 還能不能再放一張新單；只有把 `MaxOrders` 設得比宿主的 256 小時才需要問 |

使用時要注意：

- **三個回呼都要轉**，包括 `on_order_state`。漏掉它，委託簿就不知道有變更在途。`untracked_reports()` 應恆為 0。
- **同價位的先後是送出的順序。** venue 由 core 選擇，回報不帶 venue，所以有多個交易所時不能拿來估計某一家的排隊位置。
- 改單後的順位依交易所而定，由建構參數 `ReplacePriority` 指定。預設 `ALWAYS_LOST`（一律重排，如 OUCH 5.0）；`KEPT_ON_REDUCE` 是同價減量時保留順位（如本專案的模擬器）。
- 市價單先以中價出現，收到 `SENT` 後改用實際送出的保護限價。
- `OwnOrderView` 的指標只在下一次餵入回呼之前有效。

容量與結構：每邊一個連續、依價格排序的陣列，每條腿 16 B，最佳價在尾端。一張單最多三條腿，每邊固定 `3 × MaxOrders` 格，所以不會滿，也不需要擴充。`./build-release/bench_own_order_book` 可量測在自己機器上的成本。

較簡單的 `OwnOrderTracker` 仍然保留，適合只送 IOC、從不改單或撤單的策略（例如 `pairs_spread.hpp`）。

### 宿主排隊：現在送不出去的動作先等著 {#order-queue}

預設情況下，送不出去的決策會立刻以 `THROTTLED` 拒絕，由策略自己重試。開啟排隊後，宿主替策略保留最新的決策，等可以送的時候再送。**預設關閉**；沒有定義 `queue_config` 的策略，佇列不會編譯進宿主，行為與延遲都不變。

```cpp
[[nodiscard]] llts::strategy::QueueConfig queue_config() const noexcept {
    return {.enabled = true, .ttl_ns = 10'000'000, .max_queued_new = 16, .max_drift_ticks = 0};
}
void on_order_state(const llts::strategy::OrderStateEvent& e) noexcept { orders_.on_order_state(e); }  // 必須有
```

| 設定 | 意思 | 預設 |
| :--- | :--- | :--- |
| `enabled` | 是否啟用 | `false` |
| `ttl_ns` | 新單、改單從最後一次決策起最多等多久（1 ns 至 1 秒） | 10 ms |
| `max_queued_new` | 最多幾張新單同時等待；超過的以 `THROTTLED` 拒絕 | 16 |
| `max_drift_ticks` | 中價自決策後移動超過這個距離就放棄；0 = 不檢查 | 0 |

**什麼時候會等：** 同一張單已有改單在途，又要再改（`CHANGE_IN_FLIGHT`）；新單、改單超過策略的訊息速率（`RATE_LIMIT`）；或意圖環已滿（`RING_FULL`）。

**訊息速率**就是 core 的 `max_msgs_per_sec` 與 `burst`（見[風控設定](#四、風控設定)），宿主自己也計一份，額度用完就先等，等到下一個 token 的時間立刻送出，不必猜重試時機。撤單不受限。額度以 core 為準：兩邊算得不一樣時，core 會拒絕並附上可以重試的時間，宿主把動作放回原來的順位、沿用原來的 ID，時間到了再送；策略看到的是 `QUEUED`，原因 `CORE_THROTTLED`，不是拒絕。以下情況不放回，照一般拒絕處理：送出後已要求撤單、期間交易停止過、該決策指定 `NEVER`，或這張新單後面已經又送出改單。交易所回的 `THROTTLED` 沒有重試時間，一律當作拒絕。

| 目前的情況 | 新決策 | 結果 |
| :--- | :--- | :--- |
| 改單在途 | 再改單 | 等待；已有等待中的改單就被取代，只留最新的一筆 |
| 改單在途 | 撤單 | 立刻交給 core，由 core 在改單有結果後送出；等待中的改單作廢 |
| 已要求撤單 | 改單 | 以 `THROTTLED` 拒絕，撤單不會收回 |
| 新單還在等 | 改單 | 直接修改等待中的新單，不送封包；策略收到 `REPLACED`，順位不變 |
| 新單還在等 | 撤單 | 直接移除，不送封包；策略收到 `CANCELED` |

**送出順序：** 先撤單，再改單，最後新單；同類依先後順序。有速率限制時，新決策不會越過已在等待的動作：有改單在等，新單就跟著等。改單有結果後，等待中的改單會改以後繼 ID 為原單送出；如果委託已經在目標價量上，就省下這一筆（`DROPPED`，原因 `ALREADY_AT_TARGET`）。等待期間成交量已達到改單的新總量時，改送撤單。

**風控在送出時才做**，等待中的動作不預扣曝險，所以策略計算部位上限時要把等待中的量算進去（`leg::kAll`，而不是 `kMayTrade`）。

**等待中的動作可能被放棄。** 策略會收到 `DROPPED` 與原因：等太久（`EXPIRED`）、價格偏離（`PRICE_DRIFT`）、委託已結束（`ORDER_DONE`）、交易停止（`TRADING_LOCKED`、`KILLED`）、交易所斷線或 gateway 崩潰（`SESSION_DROPPED`）、core 重啟或接手（`CORE_CHANGED`）、行情重新開始（`MARKET_RESTARTED`）。

- 新單被放棄時，另外收到 `REJECTED 'O'`，這張單就此結束。
- 改單被放棄時，另外收到 `REJECTED 'U'`，原單照舊。例外：前一筆改單還在途時只有 `DROPPED`，因為回報只帶原單 ID，會和前一筆的結果混淆。
- 撤單不會逾時，也不會被放棄。

單筆決策可以用 `StrategyDecision::queue` 覆寫：`NEVER` 一律不等，`ALLOW` 允許等待。預設（`STRATEGY_DEFAULT`）依設定，但 IOC、FOK 與市價單不等。等待的市價單在送出時才依當時的行情計算保護價。

`OwnOrderBook` 已支援這些狀態：開啟排隊後，用 `o->target_price()` 判斷報價是否已經朝目標前進，只有 `o->cancel_requested()` 時才不能再改。反應沒有延遲時（零延遲回測），策略會看到自己的報價立刻改變最佳價，因此仍需要最短重報間隔，否則會不停追自己的單。

**完整範例：`examples/strategies/queued_touch_mm.hpp`。** 每邊一張報價，一直朝最新的最佳價移動。和不排隊的寫法相比，只有四處不同：

1. 定義 `queue_config()` 開啟排隊，並實作 `on_order_state()`。
2. 用 `target_price()` 判斷報價要去哪裡，而不是看有沒有變更在途。
3. 不必自己重試。被放棄的動作（`DROPPED`）也不用處理，下一次行情更新會依當時的市場重新決定。
4. 改單沿用原本的總量，因此全部成交也不會超過庫存上限。

同一個策略開啟與關閉排隊的回測比較（`QueueVenue`、80,000 步合成行情，`tests/test_queued_strategy.cpp` 會印出）：

| 速率上限 | 延遲 | 排隊：送給 core／被拒 | 不排隊：送給 core／被拒 | 成交筆數（排隊／不排隊） |
| :--- | :--- | :--- | :--- | :--- |
| 無 | 實測分布 | 8,635 / 942 | 8,109 / 2,021 | 3,797 / 3,699 |
| 每秒 5,000 筆 | 10 µs | 7,125 / 130 | 15,709 / 8,569 | 3,784 / 3,775 |
| 每秒 5,000 筆 | 實測分布 | 7,120 / 939 | 13,578 / 8,093 | 3,455 / 3,422 |

有速率上限時，排隊讓送出的訊息少了約一半，成交筆數略多。這是合成行情的結果，只說明機制，不代表實盤獲利。實測延遲下，排隊時剩下的拒絕約八成是改單送到時原單已經成交（`UNKNOWN_ORDER`），其餘是 `POST_ONLY` 會穿價；沒有動作因為等太久而被放棄。

## 三、每筆委託的 TIF、OrderType 與交易所語意

`PipelineConfig::default_tif` 是預設值；`StrategyDecision::tif` 可以逐筆覆寫（`strategy::kDefaultTif` 代表用預設值），新單與改單都適用。`StrategyDecision::order_type` 預設 `LIMIT`，也可指定 `exec::OuchOrderType::MARKET`（僅 `NEW_ORDER`）：送市價單時 `price_ticks` 可填 `0`；策略宿主會把它轉成**有保護的 IOC 限價單**（價格 = 對側最差可見檔位 ±`PipelineConfig::market_protection_ticks`），回測與節點相同；沒有對側檔位時本地拒絕（`INVALID_PRICE`）。下表的 `MARKET` 列描述的是交易所模擬器收到原生市價單時的行為。

| TIF / 委託類型 | `ExchangeVenue`（`ExchangeSimulator`） | `QueueVenue`（佇列回測） |
| :--- | :--- | :--- |
| `DAY` / `GTC` | 吃得到就成交，剩餘掛簿 | 同左；剩餘量排在該價位既有量之後 |
| `IOC` | 吃得到的成交，剩餘撤銷（reason 2）；改單帶 `IOC` 亦同、不留掛簿 | 同左 |
| `FOK` | 新單可成交量不足即「接受後撤銷」（reason 3），0 成交；改單帶 `FOK` 量不足則拒絕（`INVALID_PRICE`）、原單不動 | 同左（以顯示量扣除已虛擬吃掉的量計算） |
| `POST_ONLY` | 新單會吃到流動性（或 `MARKET`）就拒絕（`INVALID_PRICE`）；改單會穿價也拒絕，原單不動 | 同左 |
| `MARKET` | 掃穿對側所有可見檔位，剩餘未成交量一律撤銷（reason 2），絕不掛簿 | 同左 |

自成交防範（STP）：`ExchangeSimulator` 依委託的 `StpMode`（`PipelineConfig::stp_mode`）處理，新單、市價單與會穿價的改單都適用；`QueueVenue` 一律「撤新單」，不讀 `StpMode`。

## 四、風控設定

回測與實盤共用**同一個交易核心**（組 C 決議 1）與同一套前置風控（R2-3）：設定型別是 `risk::RiskLimits`（`include/llts/risk/pretrade_engine.hpp`），檢查由 `risk::PreTradeRiskEngine` 執行。`TradingPipeline` 內的 `core::TradingCore` 以 `PipelineConfig::risk` 作為每個策略 sid 的限額；`llts_node` 的 core 每個策略 sid 持有一個引擎（`StrategyBudget` 就是 `risk::RiskLimits` 的別名）。兩邊跑的是同一份程式碼、同樣的檢查順序，同一筆委託得到同一個拒絕原因。`exec::PreTradeRiskConfig` 保留為 `risk::RiskLimits` 的別名，舊程式不必改型別名。

| 欄位 | 意義 | 預設 |
| :--- | :--- | :--- |
| `max_long_pos` / `max_short_pos` | 最壞在途曝險：買單 `pos + pending_buy + qty <= max_long_pos`；賣單 `pos - pending_sell - qty >= -max_short_pos`。**兩者都是正數上限**（見下方「空方上限的正負號」） | 1000 / 1000 |
| `max_order_qty`、`max_notional_ticks` | 單筆數量與名目（`price * qty`）上限 | 500 / 1e11 |
| `price_collar_bps` | 限價偏離參考價（BBO 中價）上限，0 = 關閉；尚無中價時略過 | 500 |
| `max_open_orders` | 在場委託筆數上限（只檢查新單），0 = 不限 | 0 |
| `max_msgs_per_sec`、`burst` | 新單、改單的整數 token bucket；超過回傳 `THROTTLED`，**撤單不受限**，0 = 關閉。開啟[宿主排隊](#order-queue)時改為等到有額度再送 | 0 |
| `max_loss_ticks` | 以 BBO 中價計算已實現 + 未實現損益，`<= -max_loss_ticks` 即急停並全撤，0 = 關閉 | 0 |
| `self_trade_prevention` | 新單、市價單或改單會碰到自己反方向在場委託（含撤單在途者）時拒絕（`SELF_TRADE`），不送出 | `false` |
| `trading_armed`、`kill_flag` | 未武裝或急停時拒絕新單與改單；撤單永遠放行 | `false`（RSK-07）/ `false` |

`trading_armed` 預設為 `false`（RSK-07 fail-safe：未明確解鎖前一律拒單）。`phase6_pipeline_config()` 已設為 `true`；自行建構 `PipelineConfig{}` 時須手動設定 `risk.trading_armed = true`，否則管線的 core 以 LOCKED 啟動，新單與改單都會以 `TRADING_LOCKED` 的 `REJECTED` 回報被拒。執行中可用 `set_trading_armed()` 切換。core 的各 sid 引擎本身不看這個欄位，而是跟隨 core 的上膛狀態（管線在 `reset` 時依 `risk.trading_armed` 設定；節點跟隨 `ARM_TRADING` / `DISARM_TRADING`）。

檢查順序（第一個失敗者為拒絕原因，管線與 core 相同）：

| # | 原因 | 檢查 |
| :--- | :--- | :--- |
| 1 | `KILL_SWITCH` | kill flag（人工或虧損上限觸發） |
| 2 | `TRADING_LOCKED` | 未武裝 |
| 3 | `DUPLICATE_ORDER` | client order id 已使用 |
| 4 | `INVALID_PRICE` | 價格 `<= 0` |
| 5 | `INVALID_QTY` | 數量 `<= 0`、超過 `max_order_qty`、方向不是 BUY / SELL |
| 6 | `INVALID_PRICE` | 超出價格護欄 |
| 7 | `RISK_LIMIT` | 名目超限 |
| 8 | `RISK_LIMIT` | 在場委託數已滿（只檢查新單） |
| 9 | `RISK_LIMIT` | 最壞部位超限（core 另加帳戶上限 `risk::AccountLimits`） |
| 10 | `THROTTLED` | 訊息頻率 |
| 11 | `SELF_TRADE` | 自成交（只在 `self_trade_prevention` 開啟時檢查） |

組 C 決議 1 之後管線內就是 core，帳本相同（`oms()` 回傳的 `PipelineLedger` 是 core 帳本的唯讀檢視）；STP 檢查整個帳戶（跨策略）的在場單，管線只有一個策略時等同本策略，並可用 `StpPolicy::CANCEL_RESTING` 改成「撤掉被穿的舊單、放行新單」。`InlinePreTradeRisk`（Tier 1 / 硬體鏡像）的護欄、名目、最壞部位與 STP 判斷也改用同一組 `risk::rules` 函式。`llts_node` 的 core 在上述 11 項通過後，另外執行 Tier 1 閘門（RSK-01/02：全域／帳戶／策略／商品多層 kill、漲跌停帶、行情過期、含 `hw_reserved` 的最壞曝險），這些是節點獨有、回測沒有對應的檢查。 節點上 core 放行之後，`ord-gw` 還會拒送決策超過 20 ms 的新單與改單（`RISK_LIMIT`，見[訂單年齡上限](/specs/core-modules#order-age)）。

回測與節點要用同一份設定時，直接把同一個物件給兩邊：

```cpp
core::PipelineConfig pc = phase6_pipeline_config(1);
pc.risk.max_open_orders = 4;
pc.risk.self_trade_prevention = true;
backtest::NodeLockstepConfig nc{};
nc.budget = pc.risk;   // 節點 core 用同一份 risk::RiskLimits
```

### 空方上限的正負號（R2-6）與遷移 {#short-limit-sign}

LLTS 所有空方上限現在都是**正數大小**：`max_short_pos = 150` 允許最壞部位到 `-150`。適用 `risk::RiskLimits`（`PipelineConfig::risk`、`StrategyBudget`）、`risk::AccountLimits`、`InstrumentRiskConfig`（`InlinePreTradeRisk`）與 Phase 0 的 `core::RiskConfig`。

| 舊寫法 | 新寫法 | 說明 |
| :--- | :--- | :--- |
| `pcfg.risk.max_short_pos = -150;` | `pcfg.risk.max_short_pos = 150;` | 舊的負數寫法仍被接受，視為同一個上限（`-150 == 150`），既有設定不會改變行為；新程式請寫正數 |
| `core::StrategyBudget b{200, 200, 10, ...}`（依位置初始化） | `risk::RiskLimits{.max_long_pos = 200, .max_short_pos = 200, .max_order_qty = 10, ...}` | 欄位順序改變，請改用指定初始化 |
| `b.max_long` / `b.max_short` | `b.max_long_pos` / `b.max_short_pos` | `StrategyBudget`、`AccountLimits` 的欄位改名 |
| `PipelineConfig::guard.max_loss_ticks` 等 | `PipelineConfig::risk.max_loss_ticks` 等 | `PipelineRiskGuard` 已移除，欄位併入 `risk::RiskLimits`；`local_stp` 改名 `self_trade_prevention` |
| `pipe.update_guard(g)` | `pipe.update_risk_config(limits)` | 動態開啟 `self_trade_prevention` 時仍會自動重建在場單索引 |
| core 的 `price <= 0` 回 `INVALID_QTY` | 回 `INVALID_PRICE` | 與 OMS 一致 |

以前在 `PipelineConfig` 填 `+150` 會讓所有賣單被拒；現在 `+150` 與 `-150` 意義相同。

## 五、跑回測

```cpp
#include "llts/backtest/study.hpp"
using namespace llts::backtest;

const auto rec = record_synthetic_market(phase6_recording(200'000));   // 或 MarketRecording::load(path)
BacktestConfig cfg{};
cfg.pipeline = phase6_pipeline_config(1);          // instrument 1、strategy_id 1、部位 ±150
cfg.latency = latency_measured().cfg;              // 或 latency_constant("10us", 10'000).cfg
auto bt = std::make_unique<Backtester<MyStrategy, QueueVenue>>();   // 物件很大，放 heap
bt->reset(rec, cfg, QueueVenueConfig{}, MyStrategy{});
bt->run();
// bt->fills()、bt->digest()、bt->pipeline().oms()、bt->strategy()、bt->stats()
```

- **Venue 選擇**：`QueueVenue` 重播純市場 L3 行情，我方不影響市場，掛單有佇列位置（`L3_EXACT` 或 `L2_LEVEL` + 撤單假設）；`ExchangeVenue` 把外生委託流和我方委託一起送進真正的 `ExchangeSimulator`，有市場衝擊。兩者可交叉比較。
- `run_backtest()`（`study.hpp`）只回傳摘要與成交，結束後拿不到策略或 OMS 狀態；要檢查策略內部狀態請直接用 `Backtester`。
- **零延遲迴圈**：零延遲下策略會對自己報價的 ITCH 回音再改價，時間不前進；回測器在同一時刻超過 100 萬事件會 `abort`。做市策略請設最小改價間隔或加延遲。
- **分段執行**：`run_until(ts)` 執行到指定時間就返回，可在中途操作 `pipeline()`（急停、改參數）後再呼叫 `run()` 跑完。

## 六、急停、全撤與營運事件

`TradingPipeline` 的營運入口：

| API | 行為 |
| :--- | :--- |
| `trip_kill_switch(mass_cancel = true)` | 設 kill flag（新單、改單一律 `KILL_SWITCH`），並對所有未終結委託送出撤單；若連線層（如 `CallbackTransport`）已封鎖（`!can_send()`），不更動委託為 `PENDING_CANCEL` |
| `clear_kill_switch()` | 解除 kill flag 並重新武裝虧損保護 |
| `set_trading_armed(bool)` | 上膛 / 解除上膛（解除後新單與改單以 `TRADING_LOCKED` 被拒，撤單照常） |
| `cancel_all_open()` | 只全撤，不鎖新單 |
| `submit_decisions(batch)` | 不等行情、直接送一批決策（計時器、跨腿對沖） |
| `update_risk_config(limits)` | 不重置簿與持倉，線上熱更新 `risk::RiskLimits`；保留生效中的 kill flag，頻率參數不變時保留 token；動態開啟 `self_trade_prevention` 時自動重建在場單索引 |

虧損上限、訊息頻率與自成交防範都是 `risk::RiskLimits` 的欄位（見[第四節](#四、風控設定)），預設關閉，不影響既有黃金 hash。管線的虧損上限觸發後會 `trip_kill_switch()`（含全撤），`clear_kill_switch()` 後重新生效；節點 core 的虧損上限只急停該策略、只撤該策略的委託，策略範圍的 `ARM_TRADING` 解除。

接外部回呼型 SDK 時請用 `CallbackTransport`（詳見[訂單閘道的送單與回報執行緒](/architecture/gateway-callbacks)）：連線封鎖（`!can_send()`）後剩餘批次決策會收到 `on_decision_rejected(..., TRADING_LOCKED)`，core 結案該新單或還原該改單；只要曾嘗試送出，即使傳輸層回傳失敗也視為投遞不明、保留在途曝險並呼叫 `on_order_submitted`，確保 `OwnOrderTracker` 不會漏掉已入列的早到成交。注意 `drained()` 僅在連線已封鎖（`close()` / `on_disconnect()`）且收件佇列清空後才為 `true`，連線開啟期間請以 `poll_once() != 0` 排空。

## 七、回測與模擬撮合的一致性

框架保證三條路徑在相同輸入下逐位元一致，策略開發時應該為自己的策略各跑一次：

1. `run_closed_loop_reference(rec, pcfg, strategy)`：Phase 1 同步閉環。
2. `Backtester<S, ExchangeVenue>` 零延遲：與 1 的 SHA-256 與每筆成交相同。
3. `run_socket_lockstep(rec, pcfg, strategy)`（`include/llts/backtest/socket_lockstep.hpp`）：同一策略經真實 POSIX loopback socket（UDP 行情 + TCP 委託）逐訊息同步執行，SHA-256 必須與 1 相同；不同代表傳輸或分框層有問題，而不是策略。

4. `run_node_lockstep(rec, strategy, cfg)`（`include/llts/backtest/node_lockstep.hpp`）：同一策略改走多程序節點的程式碼路徑（md-gw `capture::Market` → `StrategyHost` → core `capture::Decisions` → ord-gw OUCH adapter），只用限價 `NEW` / `CANCEL` 的策略成交紀錄必須與 1 逐筆相同。

## 七之一、放上多程序節點 `llts_node`

回測過的 `StrategyConcept` 策略**不需修改**即可在 `llts_node` 的策略程序執行：在 `apps/llts_node_strategies.hpp` 的編譯期註冊表加一行 `sup::hosted<MyStrategy>("my_strategy", "說明")`，重新建置後以 `llts_node supervisor --strategy 0=my_strategy` 啟動（`llts_node strategies` 列出所有項目）。`./build-release/node_vs_backtest` 示範同一批範例策略在回測與節點路徑上的成交比對。

節點與回測的差異（改單直接送交易所的原生改單，市價單轉成有保護的 IOC 限價、風控拒絕改由 core 非同步回報、`on_timer` 由節點定時呼叫等）與意圖環格式，見[節點策略程序與意圖環格式](/architecture/node-strategies)。

## 八、多商品與多 venue

`TradingPipeline` 一個實例只服務一個商品、一個 venue。多腿策略用 `backtest::MultiLegBacktester<Coordinator, N, VenueT>`（`include/llts/backtest/multi_leg.hpp`）：每一腿有自己的錄製行情、venue、延遲與 `TradingPipeline`，共用同一個虛擬時鐘與事件迴圈，事件順序規則與單腿 `Backtester` 相同（一腿時逐位元相同）。

策略寫成一個「協調者」，實作 `on_leg_book / on_leg_exec / on_leg_submitted / on_leg_rejected`，每個回呼都帶腿的編號。`on_leg_book` 的 `out` 只能對當下這一腿下單；對其他腿下單用 `LegRouter::submit(leg, decision)`，回測器會在本事件處理完、同一虛擬時間經該腿的 `submit_decisions` 送出（風控、OMS 與回呼都照常）。

```cpp
const std::array<LegConfig, 2> legs{LegConfig{&rec_a, pcfg_a, lat.cfg}, LegConfig{&rec_b, pcfg_b, lat.cfg}};
auto bt = std::make_unique<MultiLegBacktester<examples::PairsSpread, 2>>();
bt->reset(legs, examples::PairsSpread{});
bt->run();   // bt->fills(i)、bt->pipeline(i)、bt->coordinator()、bt->digest()
```

每一腿的 `PipelineConfig::instrument_id` 必須與該腿錄製行情的商品相同；不同時 venue 會以 `NO_ROUTE` 拒絕。`LegConfig::queue` 可為每一腿指定 `QueueVenueConfig`（例如 `L2_LEVEL` + `PRORATA`）；`trip_kill_switch_all()` / `cancel_all_open_all()` / `clear_kill_switch_all()` 可同步控制所有腿，避免單腿急停後另一腿裸露報價；協調者若定義選用的 `on_leg_depth(leg, depth, ...)`（`HasLegDepthHook`），即可收到各腿 Top-5 深度。`delayed_copy(rec, ns)` 產生「同一個市場晚 ns 才看到」的第二個 venue，可用來研究領先／落後套利。範例見 `pairs_spread.hpp` 與 `cross_venue_arb.hpp`。
