// hw_inline_risk_gate — the physical safety gate between trigger and TX.
//
// One registered stage (G1). Pass requires ALL of:
//   global_arm, !kill_switch, !watchdog_tripped,
//   consumed_qty + order_qty <= allocated_qty_quota (pre-reserved by software risk),
//   a valid order template.
// Pass: release the order to the patcher, write back consumed/fired (+ one-shot self-lock)
//       to the CAM on the same edge, emit RULE_FIRED.
// Fail: emit RISK_BLOCKED with the reason bits in hw_flags; rule state untouched.
module hw_inline_risk_gate
  import llts_pkg::*;
(
    input  logic        clk,
    input  logic        rst_n,
    // control
    input  logic        arm,
    input  logic        kill,
    input  logic        wd_tripped,
    input  logic [31:0] bank_version,
    input  logic        tmpl_ok,
    // hit from the CAM
    input  logic        hit_valid,
    input  logic        hit_bank,
    input  logic [3:0]  hit_slot,
    input  logic [31:0] hit_instrument,
    input  logic [63:0] hit_md_price,
    input  logic [15:0] hit_tid,
    input  logic [31:0] hit_quota,
    input  logic [31:0] hit_consumed,
    input  logic [31:0] hit_order_qty,
    input  logic [31:0] hit_px_offset,
    input  logic [63:0] hit_base_clordid,
    input  logic [31:0] hit_fired,
    input  logic        hit_one_shot,
    // write-back to the CAM (combinational, applied on the G1 edge)
    output logic        upd_en,
    output logic        upd_bank,
    output logic [3:0]  upd_slot,
    output logic [31:0] upd_consumed,
    output logic [31:0] upd_fired,
    output logic        upd_clear_en,
    // order release -> tx_template_patcher
    output logic        fire_valid,
    output logic [2:0]  fire_tid,
    output logic [63:0] fire_clordid,
    output logic [63:0] fire_price,
    output logic [31:0] fire_qty,
    // audit (G1)
    output logic        g_audit_valid,
    output logic [7:0]  g_audit_code,
    output logic [63:0] g_audit_key,
    output logic [63:0] g_audit_clordid,
    output logic [63:0] g_audit_price,
    output logic [31:0] g_audit_qty,
    output logic [15:0] g_audit_inst,
    output logic [7:0]  g_audit_flags,
    output logic        fired_pulse,
    output logic        blocked_pulse
);

  logic [63:0] clordid_d;
  logic [63:0] price_d;
  logic        over_quota;
  logic [7:0]  reasons;

  always_comb begin
    clordid_d  = hit_base_clordid + {32'd0, hit_fired};
    price_d    = hit_md_price + {{32{hit_px_offset[31]}}, hit_px_offset};
    over_quota = ($signed({{32{hit_consumed[31]}}, hit_consumed}) + $signed({{32{hit_order_qty[31]}}, hit_order_qty}))
               > $signed({{32{hit_quota[31]}}, hit_quota});
    reasons = 8'd0;
    if (!arm)       reasons = reasons | HAL_BLOCK_DISARMED;
    if (kill)       reasons = reasons | HAL_BLOCK_KILLED;
    if (wd_tripped) reasons = reasons | HAL_BLOCK_WATCHDOG;
    if (over_quota) reasons = reasons | HAL_BLOCK_QUOTA;
    if (!tmpl_ok)   reasons = reasons | HAL_BLOCK_BAD_TEMPLATE;
  end

  wire pass = hit_valid && (reasons == 8'd0);

  assign upd_en       = pass;
  assign upd_bank     = hit_bank;
  assign upd_slot     = hit_slot;
  assign upd_consumed = hit_consumed + hit_order_qty;
  assign upd_fired    = hit_fired + 32'd1;
  assign upd_clear_en = hit_one_shot;

  // The template id is validated (< HAL_NUM_TEMPLATES) by tmpl_ok before it is used.
  /* verilator lint_off UNUSEDSIGNAL */
  wire [12:0] unused_tid_hi = hit_tid[15:3];
  /* verilator lint_on UNUSEDSIGNAL */

  always_ff @(posedge clk) begin
    if (!rst_n) begin
      fire_valid      <= 1'b0;
      fire_tid        <= '0;
      fire_clordid    <= '0;
      fire_price      <= '0;
      fire_qty        <= '0;
      g_audit_valid   <= 1'b0;
      g_audit_code    <= '0;
      g_audit_key     <= '0;
      g_audit_clordid <= '0;
      g_audit_price   <= '0;
      g_audit_qty     <= '0;
      g_audit_inst    <= '0;
      g_audit_flags   <= '0;
      fired_pulse     <= 1'b0;
      blocked_pulse   <= 1'b0;
    end else begin
      fire_valid      <= pass;
      fire_tid        <= hit_tid[2:0];
      fire_clordid    <= clordid_d;
      fire_price      <= price_d;
      fire_qty        <= hit_order_qty;
      g_audit_valid   <= hit_valid;
      g_audit_code    <= pass ? 8'(HW_AUDIT_CODE_RULE_FIRED) : 8'(HW_AUDIT_CODE_RISK_BLOCKED);
      g_audit_key     <= {16'd0, bank_version, 12'd0, hit_slot};
      g_audit_clordid <= clordid_d;
      g_audit_price   <= price_d;
      g_audit_qty     <= hit_order_qty;
      g_audit_inst    <= hit_instrument[15:0];
      g_audit_flags   <= pass ? {7'd0, hit_bank} : reasons;
      fired_pulse     <= pass;
      blocked_pulse   <= hit_valid && !pass;
    end
  end

  /* verilator lint_off UNUSEDSIGNAL */
  wire [15:0] unused_inst_hi = hit_instrument[31:16];
  /* verilator lint_on UNUSEDSIGNAL */

endmodule
