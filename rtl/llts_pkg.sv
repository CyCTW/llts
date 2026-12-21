// AUTO-GENERATED FILE — DO NOT EDIT DIRECTLY.
// Source: schema/canonical_events.yaml
// Generator: scripts/codegen/gen_schema.py
/* verilator lint_off UNUSEDPARAM */
package llts_pkg;

  localparam logic [7:0]  SCHEMA_VERSION = 8'd1;
  localparam int unsigned BLOCK_SIZE = 64;
  localparam logic [63:0] SCHEMA_HASH = 64'hDD8FB5DC034BDAFD;

  typedef enum logic [15:0] {
    EVENT_TYPE_NONE = 16'd0,
    EVENT_TYPE_PADDING = 16'd1,
    EVENT_TYPE_MARKET_DELTA = 16'd10,
    EVENT_TYPE_MARKET_BOOK5_SNAPSHOT = 16'd11,
    EVENT_TYPE_ORDER_INTENT = 16'd20,
    EVENT_TYPE_EXECUTION_REPORT = 16'd21,
    EVENT_TYPE_CONTROL_COMMAND = 16'd30,
    EVENT_TYPE_HW_AUDIT = 16'd40
  } event_type_e;

  typedef enum logic [15:0] {
    EVENT_FLAGS_FLAG_NONE = 16'd0,
    EVENT_FLAGS_FLAG_END_OF_PACKET = 16'd1,
    EVENT_FLAGS_FLAG_BATCH_CONT = 16'd2,
    EVENT_FLAGS_FLAG_REPLAY = 16'd4,
    EVENT_FLAGS_FLAG_STALE = 16'd8,
    EVENT_FLAGS_FLAG_PADDING = 16'd16
  } event_flags_e;

  typedef enum logic [7:0] {
    SIDE_NONE = 8'd0,
    SIDE_BUY = 8'd1,
    SIDE_SELL = 8'd2
  } side_e;

  typedef enum logic [7:0] {
    MARKET_DELTA_ACTION_NONE = 8'd0,
    MARKET_DELTA_ACTION_ADD = 8'd1,
    MARKET_DELTA_ACTION_MODIFY = 8'd2,
    MARKET_DELTA_ACTION_DELETE = 8'd3,
    MARKET_DELTA_ACTION_TRADE = 8'd4,
    MARKET_DELTA_ACTION_CLEAR = 8'd5,
    MARKET_DELTA_ACTION_LEVEL_SET = 8'd6
  } market_delta_action_e;

  typedef enum logic [7:0] {
    ORDER_ACTION_NONE = 8'd0,
    ORDER_ACTION_NEW = 8'd1,
    ORDER_ACTION_CANCEL = 8'd2,
    ORDER_ACTION_REPLACE = 8'd3
  } order_action_e;

  typedef enum logic [7:0] {
    TIME_IN_FORCE_DAY = 8'd0,
    TIME_IN_FORCE_IOC = 8'd1,
    TIME_IN_FORCE_FOK = 8'd2,
    TIME_IN_FORCE_GTC = 8'd3
  } time_in_force_e;

  typedef enum logic [7:0] {
    EXEC_TYPE_NONE = 8'd0,
    EXEC_TYPE_NEW_ACK = 8'd1,
    EXEC_TYPE_PARTIAL_FILL = 8'd2,
    EXEC_TYPE_FILL = 8'd3,
    EXEC_TYPE_CANCELED = 8'd4,
    EXEC_TYPE_REJECTED = 8'd5,
    EXEC_TYPE_CANCEL_REJECTED = 8'd6,
    EXEC_TYPE_EXPIRED = 8'd7,
    EXEC_TYPE_REPLACED = 8'd8
  } exec_type_e;

  typedef enum logic [7:0] {
    ORDER_STATUS_NONE = 8'd0,
    ORDER_STATUS_PENDING_NEW = 8'd1,
    ORDER_STATUS_WORKING = 8'd2,
    ORDER_STATUS_PARTIALLY_FILLED = 8'd3,
    ORDER_STATUS_PENDING_CANCEL = 8'd4,
    ORDER_STATUS_FILLED = 8'd5,
    ORDER_STATUS_CANCELED = 8'd6,
    ORDER_STATUS_REJECTED = 8'd7,
    ORDER_STATUS_UNKNOWN = 8'd8,
    ORDER_STATUS_PENDING_REPLACE = 8'd9
  } order_status_e;

  typedef enum logic [7:0] {
    REJECT_REASON_NONE = 8'd0,
    REJECT_REASON_RISK_LIMIT = 8'd1,
    REJECT_REASON_KILL_SWITCH = 8'd2,
    REJECT_REASON_INVALID_PRICE = 8'd3,
    REJECT_REASON_INVALID_QTY = 8'd4,
    REJECT_REASON_UNKNOWN_ORDER = 8'd5,
    REJECT_REASON_TRADING_LOCKED = 8'd6,
    REJECT_REASON_DUPLICATE_ORDER = 8'd7,
    REJECT_REASON_SELF_TRADE = 8'd8,
    REJECT_REASON_THROTTLED = 8'd9,
    REJECT_REASON_STRATEGY_FAULTED = 8'd10,
    REJECT_REASON_FENCED = 8'd11,
    REJECT_REASON_NO_ROUTE = 8'd12,
    REJECT_REASON_INVALID_ACTION = 8'd13
  } reject_reason_e;

  typedef enum logic [15:0] {
    CONTROL_CMD_TYPE_NONE = 16'd0,
    CONTROL_CMD_TYPE_ARM_TRADING = 16'd1,
    CONTROL_CMD_TYPE_DISARM_TRADING = 16'd2,
    CONTROL_CMD_TYPE_KILL_SWITCH = 16'd3,
    CONTROL_CMD_TYPE_UPDATE_PARAM = 16'd4,
    CONTROL_CMD_TYPE_LOCK_NEW_ORDERS = 16'd5,
    CONTROL_CMD_TYPE_CANCEL_ALL = 16'd6,
    CONTROL_CMD_TYPE_RELOAD_CONFIG = 16'd7,
    CONTROL_CMD_TYPE_STRATEGY_FAULTED = 16'd8,
    CONTROL_CMD_TYPE_MASS_CANCEL_STRATEGY = 16'd9,
    CONTROL_CMD_TYPE_RECONCILE_REQUEST = 16'd10,
    CONTROL_CMD_TYPE_CORE_FAILOVER = 16'd11
  } control_cmd_type_e;

  typedef enum logic [7:0] {
    CONTROL_SCOPE_GLOBAL = 8'd0,
    CONTROL_SCOPE_STRATEGY = 8'd1,
    CONTROL_SCOPE_INSTRUMENT = 8'd2,
    CONTROL_SCOPE_GATEWAY = 8'd3
  } control_scope_e;

  typedef enum logic [7:0] {
    HW_AUDIT_CODE_NONE = 8'd0,
    HW_AUDIT_CODE_RULE_FIRED = 8'd1,
    HW_AUDIT_CODE_RISK_BLOCKED = 8'd2,
    HW_AUDIT_CODE_WATCHDOG_TRIP = 8'd3,
    HW_AUDIT_CODE_BANK_COMMIT = 8'd4,
    HW_AUDIT_CODE_KILL_ASSERTED = 8'd5
  } hw_audit_code_e;

  localparam logic [31:0] HAL_MAGIC = 32'h4C4C5453;
  localparam logic [31:0] HAL_SCHEMA_VER = 32'h1;
  localparam logic [31:0] HAL_RULES_PER_BANK = 32'h10;
  localparam logic [31:0] HAL_NUM_BANKS = 32'h2;
  localparam logic [31:0] HAL_NUM_TEMPLATES = 32'h8;
  localparam logic [31:0] HAL_TEMPLATE_BYTES = 32'h100;
  localparam logic [31:0] HAL_TEMPLATE_FRAME_BYTES = 32'hF0;
  localparam logic [31:0] HAL_TEMPLATE_MIN_FRAME = 32'h3C;
  localparam logic [15:0] HAL_ADDR_CTRL_BASE = 16'h0;
  localparam logic [15:0] HAL_ADDR_ARM_KILL = 16'h8;
  localparam logic [15:0] HAL_ADDR_BANK_SELECT = 16'h10;
  localparam logic [15:0] HAL_ADDR_HEARTBEAT = 16'h18;
  localparam logic [15:0] HAL_ADDR_QUOTA_EPOCH = 16'h20;
  localparam logic [15:0] HAL_ADDR_WD_TIMEOUT = 16'h48;
  localparam logic [15:0] HAL_ADDR_TCP_SEQ = 16'h50;
  localparam logic [15:0] HAL_ADDR_UDP_PORT = 16'h58;
  localparam logic [15:0] HAL_CTRL_BYTES = 16'h80;
  localparam logic [15:0] HAL_ADDR_RULE_BASE = 16'h1000;
  localparam logic [15:0] HAL_RULE_BANK_STRIDE = 16'h400;
  localparam logic [15:0] HAL_RULE_STRIDE = 16'h40;
  localparam logic [15:0] HAL_ADDR_TMPL_BASE = 16'h2000;
  localparam logic [15:0] HAL_TMPL_STRIDE = 16'h100;
  localparam logic [15:0] HAL_ADDR_SPACE_END = 16'h2800;
  localparam logic [31:0] HAL_STATUS_ARMED = 32'h1;
  localparam logic [31:0] HAL_STATUS_KILLED = 32'h2;
  localparam logic [31:0] HAL_STATUS_WD_TRIPPED = 32'h4;
  localparam logic [31:0] HAL_STATUS_MMIO_VIOLATION = 32'h8;
  localparam logic [7:0] HAL_BLOCK_DISARMED = 8'h1;
  localparam logic [7:0] HAL_BLOCK_KILLED = 8'h2;
  localparam logic [7:0] HAL_BLOCK_WATCHDOG = 8'h4;
  localparam logic [7:0] HAL_BLOCK_QUOTA = 8'h8;
  localparam logic [7:0] HAL_BLOCK_BAD_TEMPLATE = 8'h10;
  localparam logic [15:0] HAL_TMPL_FLAG_TCP_PATCH = 16'h1;
  localparam logic [15:0] HAL_AUDIT_SRC_ID = 16'h4857;
  localparam logic [63:0] HAL_TICK_NS = 64'h3E8;
  localparam logic [31:0] HAL_WD_TIMEOUT_DEFAULT = 32'h1388;
  localparam logic [15:0] HAL_BANK_COMMIT_RULE = 16'hFFFF;
  localparam logic [7:0] ING_ETHERTYPE_OFF = 8'hC;
  localparam logic [7:0] ING_IP_PROTO_OFF = 8'h17;
  localparam logic [7:0] ING_UDP_DPORT_OFF = 8'h24;
  localparam logic [7:0] ING_MOLD_SEQ_OFF = 8'h34;
  localparam logic [7:0] ING_MOLD_COUNT_OFF = 8'h3C;
  localparam logic [7:0] ING_MSG_LEN_OFF = 8'h3E;
  localparam logic [7:0] ING_ITCH_OFF = 8'h40;
  localparam logic [7:0] ING_MIN_TRIGGER_FRAME = 8'h64;
  localparam logic [15:0] ING_UDP_PORT_DEFAULT = 16'h6720;

  // EventHeader: 24 bytes, byte k at bits [8k+7:8k]
  typedef struct packed {
    logic [7:0] slot_count;  // off 23
    logic [7:0] schema_ver;  // off 22
    logic [15:0] src_id;  // off 20
    logic [15:0] flags;  // off 18
    logic [15:0] type_;  // off 16
    logic [63:0] ts_ns;  // off 8
    logic [63:0] seq;  // off 0
  } event_header_t;

  // PriceQty: 16 bytes, byte k at bits [8k+7:8k]
  typedef struct packed {
    logic [63:0] qty;  // off 8
    logic [63:0] price_ticks;  // off 0
  } price_qty_t;

  // MarketDeltaEvent: 64 bytes, byte k at bits [8k+7:8k]
  typedef struct packed {
    logic [7:0] reserved;  // off 63
    logic [7:0] level_idx;  // off 62
    logic [7:0] action;  // off 61
    logic [7:0] side;  // off 60
    logic [31:0] instrument_id;  // off 56
    logic [63:0] exchange_ts_ns;  // off 48
    logic [63:0] qty;  // off 40
    logic [63:0] price_ticks;  // off 32
    logic [63:0] order_ref;  // off 24
    event_header_t header;  // off 0
  } market_delta_event_t;

  // OrderIntent: 64 bytes, byte k at bits [8k+7:8k]
  typedef struct packed {
    logic [7:0] strategy_id;  // off 63
    logic [7:0] tif;  // off 62
    logic [7:0] action;  // off 61
    logic [7:0] side;  // off 60
    logic [31:0] instrument_id;  // off 56
    logic [63:0] qty;  // off 48
    logic [63:0] price_ticks;  // off 40
    logic [63:0] orig_client_order_id;  // off 32
    logic [63:0] client_order_id;  // off 24
    event_header_t header;  // off 0
  } order_intent_t;

  // ExecutionReport: 64 bytes, byte k at bits [8k+7:8k]
  typedef struct packed {
    logic [7:0] reject_reason;  // off 63
    logic [7:0] side;  // off 62
    logic [7:0] order_status;  // off 61
    logic [7:0] exec_type;  // off 60
    logic [31:0] instrument_id;  // off 56
    logic [31:0] leaves_qty;  // off 52
    logic [31:0] last_qty;  // off 48
    logic [63:0] last_price_ticks;  // off 40
    logic [63:0] exec_id;  // off 32
    logic [63:0] client_order_id;  // off 24
    event_header_t header;  // off 0
  } execution_report_t;

  // ControlCommand: 64 bytes, byte k at bits [8k+7:8k]
  typedef struct packed {
    logic [7:0] reserved;  // off 63
    logic [7:0] scope;  // off 62
    logic [15:0] cmd_type;  // off 60
    logic [31:0] target_id;  // off 56
    logic [63:0] value_ticks;  // off 48
    logic [63:0] param1;  // off 40
    logic [63:0] param0;  // off 32
    logic [63:0] command_id;  // off 24
    event_header_t header;  // off 0
  } control_command_t;

  // HwAuditEvent: 64 bytes, byte k at bits [8k+7:8k]
  typedef struct packed {
    logic [7:0] hw_flags;  // off 63
    logic [7:0] audit_code;  // off 62
    logic [15:0] instrument_id;  // off 60
    logic [31:0] qty;  // off 56
    logic [63:0] price_ticks;  // off 48
    logic [63:0] client_order_id;  // off 40
    logic [63:0] trigger_rule_id;  // off 32
    logic [63:0] hw_ts_ns;  // off 24
    event_header_t header;  // off 0
  } hw_audit_event_t;

  // MarketBook5Snapshot: 256 bytes, byte k at bits [8k+7:8k]
  typedef struct packed {
    price_qty_t [4:0] asks;  // off 176
    price_qty_t [4:0] bids;  // off 96
    logic [63:0] reserved;  // off 88
    logic [63:0] open_interest;  // off 80
    logic [63:0] turnover_ticks;  // off 72
    logic [63:0] total_volume;  // off 64
    logic [63:0] last_trade_qty;  // off 56
    logic [63:0] last_trade_price_ticks;  // off 48
    logic [63:0] exchange_ts_ns;  // off 40
    logic [63:0] exchange_seq;  // off 32
    logic [7:0] ask_valid_mask;  // off 31
    logic [7:0] bid_valid_mask;  // off 30
    logic [7:0] ask_levels;  // off 29
    logic [7:0] bid_levels;  // off 28
    logic [31:0] instrument_id;  // off 24
    event_header_t header;  // off 0
  } market_book5_snapshot_t;

endpackage
/* verilator lint_on UNUSEDPARAM */
