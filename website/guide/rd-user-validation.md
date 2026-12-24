# RD 使用者驗證紀錄

這份紀錄從**交易系統 RD（框架使用者）**的角度驗證 LLTS：只讀本站與 `docs/` 的文件學會怎麼用，依常見交易需求寫策略，在回測與模擬撮合上實際執行，遇到問題就記錄、修正，再跑完整回歸。驗證日期 2026-12-20～2026-12-21，Apple M3（macOS）；第 1–4 輪基準為 `main` 的 `242ca14`，第 5–6 輪已合併最新 `origin/main`（`41798b1`，含 Gateway 跨執行緒回呼 PR #3 與 Core WAL 反壓／混合 Journaling PR #2）。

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
| `examples/strategies/twap_slicer.hpp` | 執行演算法（TWAP 拆單） | 分片被動掛單 → 逾時改單轉 IOC 跨價（省略 `dec.side` 驗本地 STP）→ 到期以 `MARKET` 掃單；支援 `run_until` 定時驅動 |
| `examples/strategies/depth_imbalance_taker.hpp` | 多檔深度失衡 | 透過選用 `HasBookDepthHook` 讀 Top-5 深度與掃檔 VWAP，扣除自身掛單量防自回音，停損／反轉以 `MARKET` 出場 |
| `include/llts/backtest/socket_lockstep.hpp` | 回測到模擬盤一致性 | 同一策略經真實 loopback UDP + TCP 執行，結果必須與閉環及零延遲回測逐位元相同 |
| `examples/rd_strategy_lab.cpp` | 工具 | 做市、動量、TWAP、五檔失衡四個策略在三種延遲 × 兩種 venue 的結果表 |
| `tests/test_rd_strategies.cpp` | 測試 | 29 個測試、593 個斷言，涵蓋下列每個問題的重現與各策略的不變量 |

`rd_strategy_lab 200000`（20 萬步合成行情，約 3.6 秒市場時間）的部分結果：

| 策略 / venue | 延遲 | 成交 | 主動成交 | 委託訊息 | 本地風控拒單 | MTM（ticks） |
| :--- | :--- | ---: | ---: | ---: | ---: | ---: |
| 做市 / L3 佇列 | 0 | 11,067 | 0 | 19,266 | 0 | +22,147 |
| 做市 / L3 佇列 | 實測分佈 | 9,451 | 0 | 19,529 | 0 | +6,978 |
| 做市 / 全可見 | 實測分佈 | 10,123 | 0 | 19,704 | 0 | +1,677 |
| 動量 / L3 佇列 | 實測分佈 | 2,481 | 1,975 | 4,551 | 0 | −2,520 |
| 動量 / 全可見 | 實測分佈 | 2,679 | 2,181 | 4,570 | 0 | −3,018 |
| TWAP / L3 佇列 | 實測分佈 | 8（滿額 60） | 0 | 6 | 0 | +1,910 |
| 五檔失衡 / L3 佇列 | 實測分佈 | 1,944 | 1,723 | 3,917 | 0 | −15,807 |
| 五檔失衡 / 全可見 | 實測分佈 | 2,074 | 1,855 | 3,932 | 0 | −14,926 |

合成行情沒有可預測的趨勢，動量策略虧損是預期結果；這裡驗證的是框架行為，不是策略績效。

## 二、驗證流程

每一輪：選一類需求 → 只讀文件列出要用的 API 與設定 → 寫策略與測試 → 在 `QueueVenue`（L3 與 L2）、`ExchangeVenue` 和閉環上執行 → 記錄問題 → 修正 → 完整回歸。

| 輪次 | 需求 | 結果 |
| :--- | :--- | :--- |
| 第 1 輪 | 被動做市、趨勢／動量 | 10 個問題，修正 8 個，2 個列為限制 |
| 第 2 輪 | 急停、部位上限、自成交防範、回測到模擬盤一致性 | 7 個問題，修正 4 個，3 個待 owner 決定 |
| 第 3 輪 | 多商品配對、雙 venue 套利 | 4 個問題，修正 2 個，2 個為文件或限制 |
| 第 4 輪 | 3 個種子 × 3 個策略 × 3 種 venue 的不變量掃描 | 27 次執行，沒有新的重大問題 |
| 第 5 輪 | 合併最新 `main`（PR #2/#3）；市價單、TWAP 拆單、IOC/FOK 改單、Top-5 深度、Gateway 斷線與急停復原、多腿 L2 與同步急停 | 8 個問題（高 3、中 4、低 1），全數修正；另確認先前基準 S15 失敗為高負載排程搶佔所致 |
| 第 6 輪 | 策略組合（`RiskGuarded` 包覆新策略）、多腿深度 hook、減量改單轉撤單、3 種子 × 3 策略 × 4 venue 掃描 | 36 次掃描全數通過；框架層 0 新問題，修正範例包裝器與自回音失衡計算後結束迭代 |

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
| R2-3 | 中 | `TradingPipeline` 的 OMS 只實作規格 7 項檢查的 1–4；當日虧損、頻率限制、STP 只存在於 `InlinePreTradeRisk` / `MultiStrategyCore`（`llts_node` 使用）。回測時的風控比實盤弱 | — | **已修（owner 決定：統一）**：單一引擎 `risk::PreTradeRiskEngine` + 單一設定型別 `risk::RiskLimits`（`include/llts/risk/pretrade_engine.hpp`）。`TradingPipeline` 的 OMS 與 `llts_node` core 的每個策略槽位跑同一份檢查、同一個順序；`PipelineRiskGuard` 併入 `RiskLimits`（`max_loss_ticks`、`max_msgs_per_sec` + `burst`、`self_trade_prevention`，預設關閉、不改黃金 hash），core 新增價格護欄與每策略虧損上限；`InlinePreTradeRisk` 共用 `risk::rules`。`tests/test_unified_risk.cpp` 對同一隨機委託流比對管線與 core 的拒絕原因（約 2.4 萬筆新單、11 類檢查都觸發，0 差異）；`node_lockstep_tight_shared_limits_identical` 以同一份緊縮 `RiskLimits` 跑回測與節點，成交逐筆相同 |
| R2-4 | 中 | 沒有工具能確認策略在真實 socket 上與回測一致 | — | **已修**：`run_socket_lockstep()`，三個策略的 SHA-256 與閉環相同。`rd_r2_socket_paper_trading_equals_closed_loop` |
| R2-5 | 高（設計） | `apps/llts_node.cpp:603` 的 `run_strategy` 寫死兩個示範策略，多程序節點**無法載入使用者策略**，回測過的策略不能直接放上模擬盤節點 | — | **已修（owner 決定：可插拔）**：編譯期註冊表 `apps/llts_node_strategies.hpp` + `sup::hosted<S>()`，以 `--strategy <sid>=<name>` 選擇；`StrategyHost<S>` 轉譯行情／意圖／回報，意圖環格式見[節點策略程序與意圖環格式](/architecture/node-strategies#intent-ring)。`run_node_lockstep()` 證明 `EmaMomentumTaker`、`DepthImbalanceTaker`、`TwapSlicer`、`ImbalanceTaker` 在節點路徑的成交與回測逐筆相同；改單以先撤後下模擬。`tests/test_node_strategies.cpp`（含真實節點兩槽位 + `llts_node replay`） |
| R2-6 | 低（設計） | 空方上限的正負號三處不同：`PreTradeRiskConfig::max_short_pos` 是負數（`-1000`），`InlinePreTradeRisk` 的 `max_short_pos` 與 `StrategyBudget::max_short` 是正數 | 在 `PipelineConfig` 填 `+150` 會讓所有賣單被拒 | **已修（owner 決定：統一）**：所有空方上限都是正數大小（`150` 允許 `-150`），舊的負數寫法視為同一上限，既有設定行為不變。遷移說明見[策略開發指南第四節](/guide/strategy-dev#short-limit-sign)。`unified_risk_short_limit_is_a_magnitude_everywhere` |
| R2-7 | 低（設計） | 一個回測只能跑一個策略；跨策略 STP 與子帳本只在 `MultiStrategyCore` | — | **待 owner 決定**；目前可用 `RiskGuarded` 這類包裝或多腿協調者組合 |

### 第 3 輪：配對交易與雙 venue 套利

| ID | 嚴重度 | 問題與重現 | 預期 / 實際 | 處置 |
| :--- | :--- | :--- | :--- | :--- |
| R3-1 | 高 | 一個 `TradingPipeline` 只有一個商品、一個 venue；策略只看到一個 `TopOfBook`，也不能對另一條管線下單。配對與跨 venue 套利寫不出來 | — | **已修（回測）**：`MultiLegBacktester`、`LegRouter`、`TradingPipeline::submit_decisions()`。一腿時與 `Backtester` 逐位元相同（`rd_r3_multileg_one_leg_equals_backtester`）。R2-5 已讓單腿策略上節點；實盤多腿仍未支援 |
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

3 個種子 × 做市、動量、`RiskGuarded` 做市 × L3、L2 pro-rata、全可見，全部在實測延遲下執行並開啟本地 STP。每次都檢查策略委託表、OMS 與成交紀錄三方一致、部位在上限內，以及零延遲全可見回測與閉環的 SHA-256 相同。27 次執行全部通過（`rd_r4_sweep_seeds_venues_invariants`）。

### 第 5 輪：執行演算法（市價單／TWAP）、五檔深度、Gateway 回呼斷線與營運控制

先驗證合併 `origin/main`（`41798b1`，PR #2 + PR #3）後的基準測試（Release 36/36 全過，確認先前 S15 失敗源於主機高負載造成 SPMC 快消費者被搶佔超過環長；`llts_node supervisor --split-gateway-rx --replay` 亦通過 `replay status=OK`）。隨後從 RD 使用者角度實作 TWAP 拆單、五檔深度失衡與 `CallbackTransport` 整合，發現並修正下列問題：

| ID | 嚴重度 | 問題與重現 | 預期 / 實際 | 處置 |
| :--- | :--- | :--- | :--- | :--- |
| R5-1 | 高 | `trading_pipeline.hpp:1122`：`PipelineRiskGuard::local_stp` 對 `REPLACE_ORDER` 讀取 `dec.side`（預設 `Side::NONE`），而非向 OMS 查原單方向；且對 `MARKET` 單未攔截反側掛單 | 改買單不填 `dec.side` 時預期正常改單；實際 `o.side == NONE` 全不相等且 `buy == false`，把所有賣單誤判為 `SELF_TRADE` | **已修**：改單由 `oms_.find_order(dec.orig_clord_id)->side` 取得方向；`MARKET` 單視同穿越所有反側在場單。`rd_r5_local_stp_replace_side_and_loss_guard_rearm` |
| R5-2 | 高 | `trading_pipeline.hpp:898/939/1052/1080`（與 PR #3 `CallbackTransport` 互動）：① 連線已封鎖（`!can_send()`）時呼叫 `trip_kill_switch(true)` / `cancel_all_open()` / `service_deferred_cancels()` 仍先改 OMS 為 `PENDING_CANCEL`；② `send_order_wire()` 回傳 `false`（送單模糊、OMS 保留在途）卻不呼叫 `on_order_submitted`，早到成交排空時 `OwnOrderTracker` 漏記；③ 批次後續未送決策未通知 `on_decision_rejected` | 連線封鎖時不應汙染 OMS 狀態，且策略委託表必須與 OMS 保留的在途單一致 | **已修**：`cancel_or_defer` 與 `service_deferred_cancels` 先檢查 `can_send()`；`!can_send()` 時對剩餘批次送 `TRADING_LOCKED` 拒絕回呼；OMS 保留新單時一律呼叫 `after_order_sent` 與 `on_order_submitted`。`rd_r5_callback_transport_disconnect_oms_and_tracker_parity` |
| R5-3 | 高 | `market_maker_mvp.hpp:25`、`trading_pipeline.hpp:536`、`queue_venue.hpp:642`：`OuchOrderType::MARKET` 在 `OuchCodec` 與 `ExchangeSimulator` 已支援且列於協定規格，但 `StrategyDecision` 與 `TradingPipeline` 無法送出，且 `QueueVenue` 完全忽略 `order_type`（`price_ticks = 0` 被拒 `INVALID_QTY`，有價時當限價單掛簿） | 兩邊 venue 都應支援 `MARKET` 掃檔並撤銷未成交餘量（不掛簿），且風控以 BBO 中價檢核名目金額 | **已修**：新增 `StrategyDecision::order_type`、`OuchEnterOrderTemplate::set_order_type()`；`TradingPipeline` 以 BBO 中價做市價單風控評估；`QueueVenue` 實作與 `ExchangeSimulator` 一致的 `MARKET` / `POST_ONLY` / `FOK` / STP 語意。`rd_r5_market_orders_parity_both_venues`、`rd_r5_twap_slicer_passive_to_ioc_to_market_and_timer_consistency` |
| R5-4 | 中 | `exchange_simulator.hpp:965/1066`、`queue_venue.hpp:745/770`：改單帶 `IOC` 或 `FOK` 時，兩邊 venue 皆忽略 TIF 並將未成交餘量掛簿 | 被動轉主動（`REPLACE` + `IOC`）未成交餘量應撤銷（reason 2）；`FOK` 量不足應拒絕且原單不動 | **已修**：兩個 venue 同步支援 `REPLACE` 的 `IOC`（不掛簿、撤餘量）與 `FOK`（全額不足即拒絕）。`rd_r5_replace_ioc_and_fok_parity_both_venues` |
| R5-5 | 中 | `trading_pipeline.hpp:590/1015`：`max_loss_ticks` 觸發後 `loss_tripped_` 永久鎖死；依指南呼叫 `oms().clear_kill_flag()` 恢復後虧損保護完全失效，且無線上熱更新風控上限入口 | 解除急停後應重新武裝虧損保護，並可不重置持倉調整風控參數 | **已修**：`check_loss_guard` 改檢查 `oms_.config().kill_flag`；新增 `clear_kill_switch()`、`update_guard()`（動態開 `local_stp` 自動重建索引）、`update_risk_config()`。`rd_r5_local_stp_replace_side_and_loss_guard_rearm` |
| R5-6 | 中 | `trading_pipeline.hpp:875`：管線內已有 `L3OrderBook::extract_top_levels<5>()`，但策略僅能收到 Level-1 `TopOfBook`，無法計算五檔深度失衡或掃檔 VWAP | 應提供零成本的選用多檔深度回呼 | **已修**：新增 `md::BookDepth<5>`、`L3OrderBook::top_depth<5>()` 與選用 `HasBookDepthHook`（`on_book_depth`），亦相容 `dry_run()` 與 `MultiLegBacktester`（`HasLegDepthHook`）。`rd_r5_depth_imbalance_taker_top5_hook_and_dry_run_purity` |
| R5-7 | 中 | `multi_leg.hpp:143/312`：`MultiLegBacktester` 寫死 `QueueVenueConfig{}`（無法跑 L2 假設），且缺少跨腿同步急停 API | 應支援每腿自訂佇列設定與全腿同步急停 | **已修**：`LegConfig::queue`、新增 `trip_kill_switch_all()` / `cancel_all_open_all()` / `clear_kill_switch_all()`。`rd_r5_multileg_l2_venue_config_and_cross_leg_kill_switch` |
| R5-8 | 低 | `own_order_tracker.hpp:16` 註解寫錯舊函式名 `on_decision_result`；`gateway-callbacks.md` 未明說 `drained()` 僅在連線封鎖後才為真（連線開啟時誤用 `while (!wire.drained())` 會無窮迴圈） | 文件與註解應與實作一致 | **已修**：修正註解、更新 `gateway-callbacks.md` 與 `strategy-dev.md` |

### 第 6 輪：策略組合、多腿深度與全矩陣掃描

驗證第 5 輪新增能力與既有策略的組合：`RiskGuarded<DepthImbalanceTaker>`、`RiskGuarded<TwapSlicer>`、`MultiLegBacktester` 的 `HasLegDepthHook`、減量改單至 `<= cum_qty` 轉撤單，以及 3 個種子 × 3 個新策略 × 4 種 venue（L3、L2 pro-rata、L2 front、全可見）共 36 次實測延遲掃描 + 零延遲閉環比對。本輪**未發現新的框架問題**；僅在範例策略層補上兩點 RD 常見陷阱並寫入指南：
- `RiskGuarded<Inner>` 補轉發 `on_book_depth`，並修正對省略 `dec.side` 的改單與 `MARKET` 單的檢查（`rd_r6_risk_guarded_depth_and_twap_composition`）。
- `DepthImbalanceTaker` 在零延遲下若把自己的被動停利單計入五檔深度失衡，會引發「掛單 → 自回音反轉 → 撤單 → 再掛單」Zeno 迴圈；扣除自身掛單量後 36 次掃描與閉環全數通過（`rd_r6_full_sweep_new_strategies_seeds_venues`）。

## 四、新增的框架 API

| API | 檔案 |
| :--- | :--- |
| `StrategyDecision::tif / order_type`、`kDefaultTif`、`HasDecisionRejectHook`、`HasBookDepthHook` | `include/llts/strategy/market_maker_mvp.hpp` |
| `md::BookDepth<N>`（含 `depth_imbalance_bps`、`sweep_vwap_ticks`）、`L3OrderBook::top_depth<N>()` | `include/llts/md/l3_order_book.hpp` |
| `OuchEnterOrderTemplate::set_tif / set_order_type` | `include/llts/exec/ouch_codec.hpp` |
| `OwnOrderTracker`、`OwnOrder`、`OwnFill` | `include/llts/strategy/own_order_tracker.hpp` |
| `OwnOrderBook`、`OwnOrderView`、`LegMask`（依價位與狀態查詢自有委託） | `include/llts/strategy/own_order_book.hpp`，說明見[策略開發](/guide/strategy-dev#own-order-book) |
| `TradingPipeline::submit_decisions / cancel_all_open / trip_kill_switch / clear_kill_switch / update_risk_config` | `include/llts/core/trading_pipeline.hpp` |
| `risk::RiskLimits`、`risk::PreTradeRiskEngine`、`risk::AccountLimits`、`risk::rules`（取代 `PipelineRiskGuard`、`StrategyBudget` 的獨立實作） | `include/llts/risk/pretrade_engine.hpp`、`include/llts/risk/risk_rules.hpp` |
| `OrderStateMachine::for_each_open / update_risk_config` | `include/llts/exec/order_state_machine.hpp` |
| `Backtester::run_until`、可寫 `pipeline()`、`clock()` | `include/llts/backtest/backtester.hpp` |
| `run_socket_lockstep` | `include/llts/backtest/socket_lockstep.hpp` |
| `MultiLegBacktester`、`LegRouter`、`LegStrategy`、`HasLegDepthHook`、`trip_kill_switch_all`、`LegConfig::queue`、`SingleStrategyCoordinator`、`delayed_copy` | `include/llts/backtest/multi_leg.hpp` |
| `QueueVenueStats::post_only_rejects / fok_kills / wrong_instrument_rejects`、`ExchangeSimulator::wrong_instrument_rejects` | 兩個 venue |

全部是新增或選用功能；既有策略不必修改，未啟用時熱路徑行為與黃金 hash 不變。

## 五、回歸與黃金 hash

每輪修正後在 Apple M3 執行 `scripts/regression.sh`（Debug ASan+UBSan、TSan、Release；乾淨建置、0 warning、全部 CTest、RTL 共模擬與 lint、確定性重播、21 個混沌情境），網站以 `npm run docs:build` 建置。結果記錄在本頁第七節。

**唯一變動的黃金 hash**：`tests/test_phase4_microopt_equivalence.cpp` 的 Phase 4 20k 閉環 seed B（`0x12345678`）由 `7ac6e298…` 變為 `6e520f50594f6032f0ff406be0ab826606183c9494a0a4438e1d298751c51eba`。原因是 R1-4：這個工作負載中恰好有一次改單讓自己的買單穿過自己的賣單。舊版模擬器記為自成交（兩筆客戶成交回報），新版以 STP 撤銷改單剩餘量，之後的路徑分岔：訊框 32,507 → 33,003，客戶成交回報 377 → 389。seed A 沒有這種改單，維持 `e74372af…`。Phase 1 閉環、Phase 6 研究矩陣、回歸腳本的 L2 pro-rata（`0f43fc67…`、`8676b92b…`）與 Phase 5 RTL 向量都不變。

## 六、待 owner 決定

1. ~~**R2-5**：`llts_node` 的策略程序是否改為可插拔~~ → owner 決定可插拔，已實作（編譯期註冊表，不用 `dlopen`），見[節點策略程序與意圖環格式](/architecture/node-strategies)。單腿策略已可放上節點；多腿協調者上節點仍未支援。
2. ~~**R2-3**：`TradingPipeline` 的 `PreTradeRiskConfig` + `PipelineRiskGuard` 與 `InlinePreTradeRisk` / `MultiStrategyCore` 是否統一成同一個風控引擎~~ → owner 決定統一，已實作（`risk::PreTradeRiskEngine`），見[策略開發指南第四節](/guide/strategy-dev#四、風控設定)。
3. ~~**R2-6**：空方上限的正負號慣例是否統一~~ → 已統一為正數大小，負數寫法相容。
4. **R2-7**：回測是否需要原生支援多策略同帳戶（子帳本與跨策略 STP）。

可能與其他工作分支重疊的地方：本分支已乾淨合併 `origin/main`（`41798b1`，含 PR #2 Journal 反壓與 PR #3 Gateway 回呼）。本分支修改了 `include/llts/sim/exchange_simulator.hpp`（R1-4 / R3-2 / R5-4）、`include/llts/core/trading_pipeline.hpp`（R1–R5）、`website/.vitepress/config.mts`（新增「使用者指南」側欄群組）與 `website/architecture/gateway-callbacks.md`（R5-8 補充 `drained()` 語意）；R3-4 的規格圖留給規格對齊審查。沒有修改 journal 程式碼。

## 七、回歸結果

見 PR 說明與下表（每輪更新）。第 5–6 輪在 Apple M3 以 `CTEST_JOBS=2 JOBS=6 scripts/regression.sh` 執行完整乾淨建置（Debug ASan+UBSan、TSan `halt_on_error=1`、Release），包含全部 36 項 CTest（含 Phase 5 Verilator RTL 共模擬與 lint、PR #2 Journal 反壓、PR #3 Gateway 回呼、21 情境混沌套件、確定性重播比對），以及 `website` 的 `npm run docs:build`。

| 輪次 | Debug（ASan+UBSan） | TSan（`halt_on_error=1`） | Release | 混沌 | 網站 |
| :--- | :--- | :--- | :--- | :--- | :--- |
| 第 1 輪（`ed5f960`） | 0 warning；30/32（高負載 load 60–100 下 `test_shm_ipc` 與混沌 S15 時序失敗） | — | — | 20/21（S15 同左） | — |
| 第 4 輪基準查驗（`64447b1`） | — | — | 32/32 PASS（確認先前 S15 失敗為高負載搶佔所致） | 21/21 PASS（3.4 s） | `docs:build` PASS |
| 第 5–6 輪（合併 `41798b1` 後完整回歸） | 0 warning；**36/36 PASS**；重播 `0f43fc67b9d62b9f` 一致（187 s） | 0 warning；**36/36 PASS**；重播 `0f43fc67b9d62b9f` 一致（848 s） | 0 warning；**36/36 PASS**；重播 `8676b92b72cd755d` 一致（88 s） | **21/21 PASS**（Debug 7.3 s / TSan 47.7 s / Release 2.9 s） | `docs:build` **PASS** |
