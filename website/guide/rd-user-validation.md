# RD 使用者驗證紀錄

這份紀錄從**交易系統 RD（框架使用者）**的角度驗證 LLTS：只讀本站與 `docs/` 的文件學會怎麼用，依常見交易需求寫策略，在回測與模擬撮合上實際執行，遇到問題就記錄、修正，再跑完整回歸。驗證日期 2026-12-20，Apple M3（macOS），基準為 `main` 的 `242ca14`。

使用方式整理在[策略開發者指南](/guide/strategy-dev)；本頁記錄過程、問題與結果。

---

## 一、範例策略與測試

| 檔案 | 需求類別 | 內容 |
| :--- | :--- | :--- |
| `examples/strategies/join_touch_mm.hpp` | 被動做市 | 雙邊 POST_ONLY 報價（追最佳價，價差夠寬時改善一檔）、依庫存傾斜、硬上限、每 20 µs 最多改價一次 |
| `examples/strategies/ema_momentum_taker.hpp` | 趨勢／動量 | 整數 EMA 交叉；IOC 吃單進場，DAY 被動停利單，停損或訊號反轉時先撤停利再 IOC 出場 |
| `examples/strategies/risk_guarded.hpp` | 事件／風控觸發 | 包住任何策略：回撤停機並全撤、含掛單量的部位上限、策略端自成交防範 |
| `examples/strategies/pairs_spread.hpp` | 多商品配對 | 兩個商品價差偏離 EMA 時一買一賣（IOC），收斂時雙腿平倉，單腿成交時先補對沖 |
| `examples/strategies/cross_venue_arb.hpp` | 雙 venue 套利 | 同商品兩個 venue，一邊買價高於另一邊賣價時同時買賣，跨 venue 淨部位維持為 0 |
| `include/llts/backtest/socket_lockstep.hpp` | 回測到模擬盤一致性 | 同一策略經真實 loopback UDP + TCP 執行，結果必須與閉環及零延遲回測逐位元相同 |
| `examples/rd_strategy_lab.cpp` | 工具 | 做市與動量策略在三種延遲 × 兩種 venue 的結果表 |
| `tests/test_rd_strategies.cpp` | 測試 | 19 個測試、271 個斷言，涵蓋下列每個問題的重現與各策略的不變量 |

`rd_strategy_lab 200000`（20 萬步合成行情，約 3.6 秒市場時間）的部分結果：

| 策略 / venue | 延遲 | 成交 | 主動成交 | 委託訊息 | 本地風控拒單 | MTM（ticks） |
| :--- | :--- | ---: | ---: | ---: | ---: | ---: |
| 做市 / L3 佇列 | 0 | 11,067 | 0 | 19,266 | 0 | +22,147 |
| 做市 / L3 佇列 | 實測分佈 | 9,451 | 0 | 19,529 | 0 | +6,978 |
| 做市 / 全可見 | 實測分佈 | 10,123 | 0 | 19,704 | 0 | +1,677 |
| 動量 / L3 佇列 | 實測分佈 | 2,481 | 1,975 | 4,551 | 0 | −2,520 |
| 動量 / 全可見 | 實測分佈 | 2,679 | 2,181 | 4,570 | 0 | −3,018 |

合成行情沒有可預測的趨勢，動量策略虧損是預期結果；這裡驗證的是框架行為，不是策略績效。

## 二、驗證流程

每一輪：選一類需求 → 只讀文件列出要用的 API 與設定 → 寫策略與測試 → 在 `QueueVenue`（L3 與 L2）、`ExchangeVenue` 和閉環上執行 → 記錄問題 → 修正 → 完整回歸。

| 輪次 | 需求 | 結果 |
| :--- | :--- | :--- |
| 第 1 輪 | 被動做市、趨勢／動量 | 10 個問題，修正 8 個，2 個列為限制 |
| 第 2 輪 | 急停、部位上限、自成交防範、回測到模擬盤一致性 | 7 個問題，修正 4 個，3 個待 owner 決定 |
| 第 3 輪 | 多商品配對、雙 venue 套利 | 4 個問題，修正 2 個，2 個為文件或限制 |
| 第 4 輪 | 3 個種子 × 3 個策略 × 3 種 venue 的不變量掃描 | 27 次執行，沒有新的重大問題，結束迭代 |

## 三、問題清單

嚴重度：**高** = 會讓策略在無警告下做錯事或停擺；**中** = 回測與模擬結果不一致或缺少必要擴充點；**低** = 文件、易用性或已知限制。行號指 `242ca14`。

### 第 1 輪：做市與動量

| ID | 嚴重度 | 問題與重現 | 預期 / 實際 | 處置 |
| :--- | :--- | :--- | :--- | :--- |
| R1-1 | 高 | `order_state_machine.hpp:97-104`：新單在 `PENDING_REPLACE` / `PENDING_CANCEL` 時收到交易所 `REJECTED`（新單被拒）被表格忽略。POST_ONLY 做市在實測延遲下，送出改單後才收到新單被拒，留下永遠 `WORKING` 的幽靈單 | 預期新單終結並釋放額度；實際 30 張幽靈單、在途買量 110、賣量 190 永不釋放，之後 150,230 次新報價全部 `RISK_LIMIT`，策略靜默停止報價 | **已修**：兩列的 `REJECTED` 改為 `APPLY_REJECT`，遲到的改撤單 `UNKNOWN_ORDER` 計為良性競態。測試 `rd_r1_oms_new_reject_while_change_in_flight_releases_exposure` |
| R1-2 | 中 | `queue_venue.hpp:630`：`QueueVenue` 把 FOK 當 IOC，可部分成交 | FOK 30 股對 20 股顯示量：`ExchangeSimulator` 0 成交，`QueueVenue` 成交 20 | **已修**：可成交量不足即「接受後撤銷」，與 `ExchangeSimulator` 相同。`rd_r1_fok_is_all_or_none_on_both_venues` |
| R1-3 | 中 | `queue_venue.hpp:621` 與 `:664`：`QueueVenue` 的 POST_ONLY 新單或改單會穿價成交 | 預期拒絕；實際主動成交 | **已修**。`rd_r1_post_only_never_takes_liquidity_on_both_venues` |
| R1-4 | 中 | `exchange_simulator.hpp:951`：會穿價的改單直接撮合，不做 STP，也不檢查 POST_ONLY | 自己的買單改價穿過自己的賣單時自成交（兩筆客戶成交回報） | **已修**：改單路徑與新單相同套用 STP（撤新／撤舊）與 POST_ONLY。`rd_r1_crossing_replace_respects_stp_on_exchange_simulator`。黃金 hash 變動見第五節 |
| R1-5 | 中 | `market_maker_mvp.hpp:22`、`trading_pipeline.hpp:518`：TIF 只能用 `PipelineConfig::default_tif`，整條管線同一種 | 動量策略要 IOC 進場、DAY 停利；做市要 POST_ONLY 報價加 IOC 對沖，無法表達 | **已修**：`StrategyDecision::tif`，`kDefaultTif` 代表沿用預設，新單與改單都適用。`rd_r1_per_order_tif_override` |
| R1-6 | 中 | `trading_pipeline.hpp:814/833/860`：本地風控拒絕與 `THROTTLED` 不通知策略 | 策略自己標記「改單在途」後若改單被本地拒絕，永遠等不到回報，該側報價卡死 | **已修**：選用 hook `on_decision_rejected(decision, reason)`（`HasDecisionRejectHook`），不定義的策略零成本。`rd_r1_local_rejects_reach_the_strategy` |
| R1-7 | 中 | 文件沒有策略開發說明：`StrategyConcept` 簽名、回呼時機、`TopOfBook` 含自己的掛單、`net_pos` 不含在途、`DecisionBatch` 上限 2、改單新 ID 只從 `REPLACED` 得知、`EXECUTED` 沒有方向。Phase 0 文件的 `on_book()` 是 `BookView` 路徑，與 `TradingPipeline` 的 `on_book_update()` 是兩套介面，文件未區分 | 只讀文件無法寫出正確的策略 | **已修**：新增[策略開發者指南](/guide/strategy-dev) |
| R1-8 | 低 | 每個策略都要自己維護委託表（`EXECUTED` 沒有方向） | — | **已修**：`strategy::OwnOrderTracker`（`include/llts/strategy/own_order_tracker.hpp`） |
| R1-9 | 低 | `QueueVenue` 的 STP 固定「撤新單」，不讀委託的 `StpMode` | `ExchangeSimulator` 支援 `NONE` / `CANCEL_OLDEST` | 限制，已寫入指南 |
| R1-10 | 低 | `study.hpp:78` 的 `run_backtest()` 執行完即丟棄策略與 OMS | 無法檢查策略內部狀態 | 寫入指南：需要時直接用 `Backtester` |

### 第 2 輪：急停、限額、自成交、一致性

| ID | 嚴重度 | 問題與重現 | 預期 / 實際 | 處置 |
| :--- | :--- | :--- | :--- | :--- |
| R2-1 | 高 | `order_state_machine.hpp:194`：`TradingPipeline` 唯一的急停是 OMS kill flag，只擋新單與改單，不撤在場單。規格模組 7 的 L2/L3 要求急停時批次撤單 | 回測中途急停後，做市的兩張報價仍在場，kill 後 10 µs 之後還成交 4 筆 | **已修**：`trip_kill_switch(mass_cancel = true)`、`cancel_all_open()`；改單在途的委託先記下，`REPLACED` 到達後撤其後繼 ID。`rd_r2_kill_switch_mass_cancels_resting_quotes_mid_backtest`、`rd_r2_mass_cancel_chases_inflight_replace_successor` |
| R2-2 | 中 | `Backtester::run()` 只能一次跑完，無法在指定時間做營運動作（急停、手動下單） | — | **已修**：`run_until(ts)` 與可寫的 `pipeline()` |
| R2-3 | 中 | `TradingPipeline` 的 OMS 只實作規格 7 項檢查的 1–4；當日虧損、頻率限制、STP 只存在於 `InlinePreTradeRisk` / `MultiStrategyCore`（`llts_node` 使用）。回測時的風控比實盤弱 | — | **部分修正**：`PipelineRiskGuard`（`max_loss_ticks`、`max_msgs_per_sec` + `burst`、`local_stp`），預設關閉、不改黃金 hash。`rd_r2_local_stp_guard`、`rd_r2_loss_and_rate_guards_in_backtest`。**兩套風控引擎是否統一，待 owner 決定** |
| R2-4 | 中 | 沒有工具能確認策略在真實 socket 上與回測一致 | — | **已修**：`run_socket_lockstep()`，三個策略的 SHA-256 與閉環相同。`rd_r2_socket_paper_trading_equals_closed_loop` |
| R2-5 | 高（設計） | `apps/llts_node.cpp:603` 的 `run_strategy` 寫死兩個示範策略，多程序節點**無法載入使用者策略**，回測過的策略不能直接放上模擬盤節點 | — | **待 owner 決定**：節點的策略程序是否改為可插拔（例如以樣板參數或註冊表載入 `StrategyConcept`），以及意圖環的格式 |
| R2-6 | 低（設計） | 空方上限的正負號三處不同：`PreTradeRiskConfig::max_short_pos` 是負數（`-1000`），`InlinePreTradeRisk` 的 `max_short_pos` 與 `StrategyBudget::max_short` 是正數 | 在 `PipelineConfig` 填 `+150` 會讓所有賣單被拒 | 指南已標註；**是否統一待 owner 決定** |
| R2-7 | 低（設計） | 一個回測只能跑一個策略；跨策略 STP 與子帳本只在 `MultiStrategyCore` | — | **待 owner 決定**；目前可用 `RiskGuarded` 這類包裝或多腿協調者組合 |

### 第 3 輪：配對交易與雙 venue 套利

| ID | 嚴重度 | 問題與重現 | 預期 / 實際 | 處置 |
| :--- | :--- | :--- | :--- | :--- |
| R3-1 | 高 | 一個 `TradingPipeline` 只有一個商品、一個 venue；策略只看到一個 `TopOfBook`，也不能對另一條管線下單。配對與跨 venue 套利寫不出來 | — | **已修（回測）**：`MultiLegBacktester`、`LegRouter`、`TradingPipeline::submit_decisions()`。一腿時與 `Backtester` 逐位元相同（`rd_r3_multileg_one_leg_equals_backtester`）。實盤多腿屬 R2-5 的範圍 |
| R3-2 | 中 | 第二腿的 `instrument_id` 忘了改（沿用預設 1），送到商品 2 的 venue 仍照常成交 | 預期拒絕 | **已修**：兩種 venue 對不屬於自己的商品回 `NO_ROUTE`。`rd_r3_venue_refuses_orders_for_another_instrument` |
| R3-3 | 低 | `QueueVenue` 同時最多 64 張自己的在場單（`kMaxOwn`），超過時以 `INVALID_QTY` 拒絕，原因碼容易誤解 | — | 限制，寫入本紀錄 |
| R3-4 | 低 | 規格頁 OMS 狀態圖沒有 R1-1 新增的 `PendingCancel/PendingReplace → Rejected` 轉移 | — | 留給規格對齊審查處理（見第六節） |

第 3 輪的實測（10 萬步，`delayed_copy` 讓第二個 venue 晚 200 µs 看到同一個市場）：

| 策略 | 單向延遲 | 結果 |
| :--- | ---: | :--- |
| 雙 venue 套利 | 10 µs | 263 次套利、跨 venue 淨部位 0、MTM +895 ticks |
| 雙 venue 套利 | 300 µs | 77 次、MTM −724 ticks（延遲超過領先時間，優勢消失） |
| 配對交易 | 10 µs | 735 次進場、297 次平倉、244 次補對沖，兩腿各 1,148 筆成交，期末兩腿皆 0 |

### 第 4 輪：掃描

3 個種子 × 做市、動量、`RiskGuarded` 做市 × L3、L2 pro-rata、全可見，全部在實測延遲下執行並開啟本地 STP。每次都檢查策略委託表、OMS 與成交紀錄三方一致、部位在上限內，以及零延遲全可見回測與閉環的 SHA-256 相同。27 次執行全部通過，沒有新問題，迭代到此結束（`rd_r4_sweep_seeds_venues_invariants`）。

## 四、新增的框架 API

| API | 檔案 |
| :--- | :--- |
| `StrategyDecision::tif`、`kDefaultTif`、`HasDecisionRejectHook` | `include/llts/strategy/market_maker_mvp.hpp` |
| `OwnOrderTracker`、`OwnOrder`、`OwnFill` | `include/llts/strategy/own_order_tracker.hpp` |
| `TradingPipeline::submit_decisions / cancel_all_open / trip_kill_switch`、`PipelineRiskGuard` | `include/llts/core/trading_pipeline.hpp` |
| `OrderStateMachine::for_each_open` | `include/llts/exec/order_state_machine.hpp` |
| `Backtester::run_until`、可寫 `pipeline()`、`clock()` | `include/llts/backtest/backtester.hpp` |
| `run_socket_lockstep` | `include/llts/backtest/socket_lockstep.hpp` |
| `MultiLegBacktester`、`LegRouter`、`LegStrategy`、`SingleStrategyCoordinator`、`delayed_copy` | `include/llts/backtest/multi_leg.hpp` |
| `QueueVenueStats::post_only_rejects / fok_kills / wrong_instrument_rejects`、`ExchangeSimulator::wrong_instrument_rejects` | 兩個 venue |

全部是新增或選用功能；既有策略不必修改，未啟用時熱路徑行為與黃金 hash 不變。

## 五、回歸與黃金 hash

每輪修正後在 Apple M3 執行 `scripts/regression.sh`（Debug ASan+UBSan、TSan、Release；乾淨建置、0 warning、全部 CTest、RTL 共模擬與 lint、確定性重播、21 個混沌情境），網站以 `npm run docs:build` 建置。結果記錄在本頁第七節。

**唯一變動的黃金 hash**：`tests/test_phase4_microopt_equivalence.cpp` 的 Phase 4 20k 閉環 seed B（`0x12345678`）由 `7ac6e298…` 變為 `6e520f50594f6032f0ff406be0ab826606183c9494a0a4438e1d298751c51eba`。原因是 R1-4：這個工作負載中恰好有一次改單讓自己的買單穿過自己的賣單。舊版模擬器記為自成交（兩筆客戶成交回報），新版以 STP 撤銷改單剩餘量，之後的路徑分岔：訊框 32,507 → 33,003，客戶成交回報 377 → 389。seed A 沒有這種改單，維持 `e74372af…`。Phase 1 閉環、Phase 6 研究矩陣、回歸腳本的 L2 pro-rata（`0f43fc67…`、`8676b92b…`）與 Phase 5 RTL 向量都不變。

## 六、待 owner 決定

1. **R2-5**：`llts_node` 的策略程序是否改為可插拔，讓 `StrategyConcept` 策略能直接放上多程序節點。
2. **R2-3**：`TradingPipeline` 的 `PreTradeRiskConfig` + `PipelineRiskGuard` 與 `InlinePreTradeRisk` / `MultiStrategyCore` 是否統一成同一個風控引擎。
3. **R2-6**：空方上限的正負號慣例是否統一。
4. **R2-7**：回測是否需要原生支援多策略同帳戶（子帳本與跨策略 STP）。

可能與其他工作分支重疊的地方：R1-4 與 R3-2 修改了 `include/llts/sim/exchange_simulator.hpp` 的改單與入口路徑；`website/.vitepress/config.mts` 新增「使用者指南」側欄群組；R3-4 的規格圖留給規格對齊審查。沒有修改 journal 或 gateway 相關程式碼。

## 七、回歸結果

見 PR 說明與下表（每輪更新）。

| 輪次 | Debug（ASan+UBSan） | TSan | Release | 混沌 | 網站 |
| :--- | :--- | :--- | :--- | :--- | :--- |
| 第 1 輪（`ed5f960`） | 0 warning；30/32，兩個失敗為 SHM 跨程序時序測試（`test_shm_ipc` 慢讀者、混沌 S15 快讀者筆數），當時機器 load average 60–100（多個 worker 同時跑回歸） | 見下 | 見下 | 20/21（S15 同上） | — |
