// hw_trigger_cam — double-bank parallel rule CAM (2 banks x 16 HalTriggerRule).
//
// Rules live in flip-flops so all 16 slots of the bank latched at SOP are compared in one
// cycle (C1); C2 priority-encodes the lowest matching slot and reads its gate fields.
// The MMIO write port (from the top) only ever targets the inactive bank; the update port
// (from hw_inline_risk_gate) writes back consumed_qty / fired_count and clears `enabled`
// for one-shot rules on the same edge the order is released.
module hw_trigger_cam
  import llts_pkg::*;
(
    input  logic        clk,
    input  logic        rst_n,
    // MMIO rule write (one qword of HalTriggerRule)
    input  logic        wr_en,
    input  logic        wr_bank,
    input  logic [3:0]  wr_slot,
    input  logic [2:0]  wr_q,
    input  logic [63:0] wr_data,
    // write-back from the gate
    input  logic        upd_en,
    input  logic        upd_bank,
    input  logic [3:0]  upd_slot,
    input  logic [31:0] upd_consumed,
    input  logic [31:0] upd_fired,
    input  logic        upd_clear_en,
    // parsed market data
    input  logic        md_valid,
    input  logic        md_bank,
    input  logic [31:0] md_instrument,
    input  logic        md_is_bid,
    input  logic        md_is_ask,
    input  logic [31:0] md_shares,
    input  logic [63:0] md_price,
    // hit -> gate
    output logic        c1_valid,
    output logic        hit_valid,
    output logic        hit_bank,
    output logic [3:0]  hit_slot,
    output logic [31:0] hit_instrument,
    output logic [63:0] hit_md_price,
    output logic [15:0] hit_tid,
    output logic [31:0] hit_quota,
    output logic [31:0] hit_consumed,
    output logic [31:0] hit_order_qty,
    output logic [31:0] hit_px_offset,
    output logic [63:0] hit_base_clordid,
    output logic [31:0] hit_fired,
    output logic        hit_one_shot
);

  localparam int unsigned NR = HAL_RULES_PER_BANK;

  logic [31:0] r_inst     [2][NR];
  logic [15:0] r_tid      [2][NR];
  logic [63:0] r_trig     [2][NR];
  logic [31:0] r_minq     [2][NR];
  logic [31:0] r_quota    [2][NR];
  logic [31:0] r_consumed [2][NR];
  logic        r_en       [2][NR];
  logic        r_ge       [2][NR];
  logic        r_ask      [2][NR];
  logic        r_oneshot  [2][NR];
  logic [63:0] r_base     [2][NR];
  logic [31:0] r_oqty     [2][NR];
  logic [31:0] r_off      [2][NR];
  logic [31:0] r_fired    [2][NR];

  // q0[47:32] rule_id, q5 rule_epoch and q7[63:32] are software bookkeeping only (not stored).

  always_ff @(posedge clk) begin
    if (!rst_n) begin
      for (int b = 0; b < 2; b++) begin
        for (int s = 0; s < int'(NR); s++) begin
          r_inst[b][s]     <= '0;
          r_tid[b][s]      <= '0;
          r_trig[b][s]     <= '0;
          r_minq[b][s]     <= '0;
          r_quota[b][s]    <= '0;
          r_consumed[b][s] <= '0;
          r_en[b][s]       <= 1'b0;
          r_ge[b][s]       <= 1'b0;
          r_ask[b][s]      <= 1'b0;
          r_oneshot[b][s]  <= 1'b0;
          r_base[b][s]     <= '0;
          r_oqty[b][s]     <= '0;
          r_off[b][s]      <= '0;
          r_fired[b][s]    <= '0;
        end
      end
    end else begin
      if (wr_en) begin
        case (wr_q)
          3'd0: begin
            r_inst[wr_bank][wr_slot] <= wr_data[31:0];
            r_tid[wr_bank][wr_slot]  <= wr_data[63:48];
          end
          3'd1: r_trig[wr_bank][wr_slot] <= wr_data;
          3'd2: begin
            r_minq[wr_bank][wr_slot]  <= wr_data[31:0];
            r_quota[wr_bank][wr_slot] <= wr_data[63:32];
          end
          3'd3: begin
            r_consumed[wr_bank][wr_slot] <= wr_data[31:0];
            r_en[wr_bank][wr_slot]       <= (wr_data[39:32] != 8'd0);
            r_ge[wr_bank][wr_slot]       <= (wr_data[47:40] == 8'd1);
            r_ask[wr_bank][wr_slot]      <= (wr_data[55:48] == 8'd1);
            r_oneshot[wr_bank][wr_slot]  <= (wr_data[63:56] != 8'd0);
          end
          3'd4: r_base[wr_bank][wr_slot] <= wr_data;
          3'd6: begin
            r_oqty[wr_bank][wr_slot] <= wr_data[31:0];
            r_off[wr_bank][wr_slot]  <= wr_data[63:32];
          end
          3'd7: r_fired[wr_bank][wr_slot] <= wr_data[31:0];
          default: ;
        endcase
      end
      if (upd_en) begin
        r_consumed[upd_bank][upd_slot] <= upd_consumed;
        r_fired[upd_bank][upd_slot]    <= upd_fired;
        if (upd_clear_en) r_en[upd_bank][upd_slot] <= 1'b0;
      end
    end
  end

  // ---------------- C1: 16 parallel comparators ----------------
  logic [NR-1:0] match_d;
  always_comb begin
    for (int s = 0; s < int'(NR); s++) begin
      match_d[s] = r_en[md_bank][s]
                && (r_inst[md_bank][s] == md_instrument)
                && (r_ask[md_bank][s] ? md_is_ask : md_is_bid)
                && (r_ge[md_bank][s] ? ($signed(md_price) >= $signed(r_trig[md_bank][s]))
                                     : ($signed(md_price) <= $signed(r_trig[md_bank][s])))
                && ($signed({32'd0, md_shares}) >= $signed({{32{r_minq[md_bank][s][31]}}, r_minq[md_bank][s]}));
    end
  end

  logic [NR-1:0] c1_match;
  logic          c1_bank;
  logic [31:0]   c1_inst;
  logic [63:0]   c1_price;

  always_ff @(posedge clk) begin
    if (!rst_n) begin
      c1_valid <= 1'b0;
      c1_match <= '0;
      c1_bank  <= 1'b0;
      c1_inst  <= '0;
      c1_price <= '0;
    end else begin
      c1_valid <= md_valid;
      c1_match <= md_valid ? match_d : '0;
      c1_bank  <= md_bank;
      c1_inst  <= md_instrument;
      c1_price <= md_price;
    end
  end

  // ---------------- C2: priority encode + read gate fields ----------------
  logic [3:0] sel;
  logic       any;
  always_comb begin
    sel = 4'd0;
    any = 1'b0;
    for (int s = int'(NR) - 1; s >= 0; s--) begin
      if (c1_match[s]) begin
        sel = 4'(s);
        any = 1'b1;
      end
    end
  end

  always_ff @(posedge clk) begin
    if (!rst_n) begin
      hit_valid        <= 1'b0;
      hit_bank         <= 1'b0;
      hit_slot         <= '0;
      hit_instrument   <= '0;
      hit_md_price     <= '0;
      hit_tid          <= '0;
      hit_quota        <= '0;
      hit_consumed     <= '0;
      hit_order_qty    <= '0;
      hit_px_offset    <= '0;
      hit_base_clordid <= '0;
      hit_fired        <= '0;
      hit_one_shot     <= 1'b0;
    end else begin
      hit_valid        <= c1_valid && any;
      hit_bank         <= c1_bank;
      hit_slot         <= sel;
      hit_instrument   <= c1_inst;
      hit_md_price     <= c1_price;
      hit_tid          <= r_tid[c1_bank][sel];
      hit_quota        <= r_quota[c1_bank][sel];
      hit_consumed     <= r_consumed[c1_bank][sel];
      hit_order_qty    <= r_oqty[c1_bank][sel];
      hit_px_offset    <= r_off[c1_bank][sel];
      hit_base_clordid <= r_base[c1_bank][sel];
      hit_fired        <= r_fired[c1_bank][sel];
      hit_one_shot     <= r_oneshot[c1_bank][sel];
    end
  end

endmodule
