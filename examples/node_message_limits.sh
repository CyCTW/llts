#!/bin/sh
# 啟動範例：帳戶與每條交易所連線各限制每秒 200 筆訊息（新單、改單、撤單都算）。
# 說明見 website/specs/core-modules.md 的「帳戶與連線的訊息上限」。
# 額外的參數會接在後面，例如：./examples/node_message_limits.sh --duration-ms 60000
#
# 額度分配（每秒）：
#   200 × 20% = 40 筆只給撤單，剩下 160 筆給新單與改單
#   策略 0 自訂 100 筆；策略 1 沒有設定，分到剩下的 60 筆
# 總和超過 160 筆，或有策略設為 0（不限）時，節點會印出原因並拒絕啟動。
set -eu
cd "$(dirname "$0")/.."
exec "${LLTS_NODE:-./build-release/llts_node}" supervisor \
    --account-rate 200 \
    --venue-rate 200 \
    --cancel-reserve 20 \
    --rate-window-us 1010000 \
    --cancel-drain-ms 10000 \
    --strategy-rate 0=100 \
    --strategy 0=queued_touch_mm \
    --strategy 1=join_touch_mm \
    --duration-ms 5000 \
    "$@"
