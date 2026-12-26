// llts_hw_top — HAL device top: MMIO register file (channel 1), double-bank rule CAM
// (channel 2), order templates (channel 3), DMA audit output (channel 4), 1 us time base
// watchdog, and the 4-module cut-through pipeline:
//
//   s_axis -> axi_eth_rx_parser -> hw_trigger_cam -> hw_inline_risk_gate -> tx_template_patcher -> m_axis
//                                                         \-> audit (RULE_FIRED / RISK_BLOCKED)
//
// Host ops:
//   * Emergency kill / arm (HAL_ADDR_ARM_KILL) and heartbeat (HAL_ADDR_HEARTBEAT) have
//     immediate priority and are accepted without waiting for RX to go idle (HAL-04 / C01).
//   * The 1 us time-base strobe (`tick`) advances unconditionally on every pulse (never gated
//     by `op_ready` or RX traffic), so the hardware watchdog always trips on time.
//   * Rule / template / bank-select writes are accepted on packet boundaries (!busy) so a bank
//     flip never tears an in-flight packet and every audit of the old bank precedes BANK_COMMIT.
module llts_hw_top
  import llts_pkg::*;
(
    input  logic          clk,
    input  logic          rst_n,
    // RX AXI4-Stream (64-bit)
    input  logic [63:0]   s_axis_tdata,
    input  logic [7:0]    s_axis_tkeep,
    input  logic          s_axis_tvalid,
    input  logic          s_axis_tlast,
    output logic          s_axis_tready,
    // MMIO posted write (BAR0 qword)
    input  logic          mmio_valid,
    input  logic [15:0]   mmio_addr,
    input  logic [63:0]   mmio_wdata,
    // 1 us time base strobe
    input  logic          tick,
    output logic          op_ready,
    // TX AXI4-Stream (64-bit)
    output logic [63:0]   m_axis_tdata,
    output logic [7:0]    m_axis_tkeep,
    output logic          m_axis_tvalid,
    output logic          m_axis_tlast,
    // DMA audit (one 64 B HwAuditEvent per valid)
    output logic          audit_valid,
    output logic [511:0]  audit_data,
    // channel 1 read side (128 B HalControlRegisters image)
    output logic [1023:0] status_regs,
    output logic          busy,
    // debug: pipeline occupancy {tx_busy, fire, hit(C2), C1, md_valid, in_pkt}
    output logic [5:0]    dbg_pipe
);

  // ---------------- registers ----------------
  logic        arm, kill, bank, wd_tripped, violation;
  logic [31:0] bank_version;
  logic [63:0] heartbeat, quota_epoch, fired_cnt, blocked_cnt, last_rx_ts, now_ns, audit_seq;
  logic [31:0] wd_timeout, wd_count;
  logic [15:0] udp_port;
  logic        pkt_bank;

  // ---------------- submodule wiring ----------------
  logic        sop, in_pkt, md_valid, md_is_bid, md_is_ask, seq_valid;
  logic [63:0] seq_value, last_mold_seq, contig_mold_seq;
  logic [15:0] seq_count;
  logic [31:0] md_instrument, md_shares;
  logic [63:0] md_price;
  logic        kill_audit_pending, wd_audit_pending;
  logic [63:0] kill_audit_ts, wd_audit_ts;

  logic        c1_valid, hit_valid, hit_bank, hit_one_shot;
  logic [3:0]  hit_slot;
  logic [31:0] hit_instrument, hit_quota, hit_consumed, hit_order_qty, hit_px_offset, hit_fired;
  logic [63:0] hit_md_price, hit_base_clordid;
  logic [15:0] hit_tid;

  logic        upd_en, upd_bank, upd_clear_en;
  logic [3:0]  upd_slot;
  logic [31:0] upd_consumed, upd_fired;

  logic        fire_valid;
  logic [2:0]  fire_tid;
  logic [63:0] fire_clordid, fire_price;
  logic [31:0] fire_qty;

  logic        g_audit_valid, fired_pulse, blocked_pulse;
  logic [7:0]  g_audit_code, g_audit_flags;
  logic [63:0] g_audit_key, g_audit_clordid, g_audit_price;
  logic [31:0] g_audit_qty;
  logic [15:0] g_audit_inst;

  logic        tmpl_ok, tx_busy;
  logic [31:0] seq_next;

  assign s_axis_tready = 1'b1;

  // ---------------- MMIO decode (pre-arbitration) ----------------
  wire aligned          = (mmio_addr[2:0] == 3'd0);
  wire in_rules         = (mmio_addr[15:11] == 5'b00010);   // 0x1000 .. 0x17FF
  wire in_tmpl          = (mmio_addr[15:11] == 5'b00100);   // 0x2000 .. 0x27FF
  wire mmio_is_arm_kill = mmio_valid && aligned && !in_rules && !in_tmpl && (mmio_addr == HAL_ADDR_ARM_KILL);
  wire mmio_is_hb       = mmio_valid && aligned && !in_rules && !in_tmpl && (mmio_addr == HAL_ADDR_HEARTBEAT);
  wire mmio_urgent      = (mmio_is_arm_kill && !kill_audit_pending) || mmio_is_hb;

  assign busy = s_axis_tvalid || in_pkt || md_valid || c1_valid || hit_valid || fire_valid ||
                g_audit_valid || tx_busy || kill_audit_pending || wd_audit_pending;
  assign op_ready = !busy || mmio_urgent;
  assign dbg_pipe = {tx_busy, fire_valid, hit_valid, c1_valid, md_valid, in_pkt};

  wire mmio_acc = mmio_valid && op_ready;
  wire tick_acc = tick;  // HAL-04 / C01: independent 1 us time base, never blocked by RX or MMIO

  wire rule_wr  = mmio_acc && aligned && in_rules && (mmio_addr[10] != bank);
  wire tmpl_wr  = mmio_acc && aligned && in_tmpl;
  wire ctl_wr   = mmio_acc && aligned && !in_rules && !in_tmpl;
  wire seq_wr   = ctl_wr && (mmio_addr == HAL_ADDR_TCP_SEQ);
  wire port_wr  = ctl_wr && (mmio_addr == HAL_ADDR_UDP_PORT);

  wire new_arm  = mmio_wdata[0];
  wire new_kill = mmio_wdata[32];

  // ---------------- submodules ----------------
  axi_eth_rx_parser u_parser (
      .clk, .rst_n,
      .s_tdata(s_axis_tdata), .s_tkeep(s_axis_tkeep), .s_tvalid(s_axis_tvalid), .s_tlast(s_axis_tlast),
      .cfg_udp_port(udp_port), .port_wr_en(port_wr),
      .sop, .seq_valid, .seq_value, .seq_count, .in_pkt, .md_valid, .md_instrument, .md_is_bid, .md_is_ask,
      .md_shares, .md_price);

  hw_trigger_cam u_cam (
      .clk, .rst_n,
      .wr_en(rule_wr), .wr_bank(mmio_addr[10]), .wr_slot(mmio_addr[9:6]), .wr_q(mmio_addr[5:3]), .wr_data(mmio_wdata),
      .upd_en, .upd_bank, .upd_slot, .upd_consumed, .upd_fired, .upd_clear_en,
      .md_valid, .md_bank(pkt_bank), .md_instrument, .md_is_bid, .md_is_ask, .md_shares, .md_price,
      .c1_valid, .hit_valid, .hit_bank, .hit_slot, .hit_instrument, .hit_md_price, .hit_tid, .hit_quota,
      .hit_consumed, .hit_order_qty, .hit_px_offset, .hit_base_clordid, .hit_fired, .hit_one_shot);

  hw_inline_risk_gate u_gate (
      .clk, .rst_n,
      .arm, .kill, .wd_tripped, .bank_version, .tmpl_ok,
      .hit_valid, .hit_bank, .hit_slot, .hit_instrument, .hit_md_price, .hit_tid, .hit_quota, .hit_consumed,
      .hit_order_qty, .hit_px_offset, .hit_base_clordid, .hit_fired, .hit_one_shot,
      .upd_en, .upd_bank, .upd_slot, .upd_consumed, .upd_fired, .upd_clear_en,
      .fire_valid, .fire_tid, .fire_clordid, .fire_price, .fire_qty,
      .g_audit_valid, .g_audit_code, .g_audit_key, .g_audit_clordid, .g_audit_price, .g_audit_qty,
      .g_audit_inst, .g_audit_flags, .fired_pulse, .blocked_pulse);

  tx_template_patcher u_tx (
      .clk, .rst_n,
      .wr_en(tmpl_wr), .wr_tid(mmio_addr[10:8]), .wr_q(mmio_addr[7:3]), .wr_data(mmio_wdata),
      .seq_wr_en(seq_wr), .seq_wr_data(mmio_wdata[31:0]), .seq_next,
      .chk_tid(hit_tid), .chk_ok(tmpl_ok),
      .fire_valid, .fire_tid, .fire_clordid, .fire_price, .fire_qty,
      .m_tdata(m_axis_tdata), .m_tkeep(m_axis_tkeep), .m_tvalid(m_axis_tvalid), .m_tlast(m_axis_tlast),
      .busy(tx_busy));

  // ---------------- control / watchdog / audit ----------------
  hw_audit_event_t aud;
  logic        aud_fire;
  logic [7:0]  aud_code;
  logic [63:0] aud_key, aud_clordid, aud_price, aud_ts;
  logic [31:0] aud_qty;
  logic [15:0] aud_inst;
  logic [7:0]  aud_flags;

  wire        hb_wr     = ctl_wr && (mmio_addr == HAL_ADDR_HEARTBEAT);
  wire        rearm_wr  = ctl_wr && (mmio_addr == HAL_ADDR_ARM_KILL) && new_arm && !arm;
  wire        wd_clear  = hb_wr || rearm_wr;
  wire [31:0] wd_next   = (wd_count == 32'hFFFF_FFFF) ? wd_count : wd_count + 32'd1;
  wire        wd_fire   = tick_acc && !wd_clear && arm && !wd_tripped && (wd_timeout != 32'd0) && (wd_next >= wd_timeout);
  wire        kill_fire = ctl_wr && (mmio_addr == HAL_ADDR_ARM_KILL) && new_kill && !kill;
  wire        bank_fire = ctl_wr && (mmio_addr == HAL_ADDR_BANK_SELECT);
  wire [63:0] seq_end   = seq_value + {48'd0, seq_count} - 64'd1;

  wire        kill_aud_busy = g_audit_valid || kill_audit_pending;
  wire        wd_aud_busy   = g_audit_valid || kill_audit_pending || kill_fire || bank_fire;

  always_comb begin
    aud_fire    = 1'b0;
    aud_code    = 8'd0;
    aud_key     = 64'd0;
    aud_clordid = 64'd0;
    aud_price   = 64'd0;
    aud_qty     = 32'd0;
    aud_inst    = 16'd0;
    aud_flags   = 8'd0;
    aud_ts      = now_ns;
    if (g_audit_valid) begin
      aud_fire    = 1'b1;
      aud_code    = g_audit_code;
      aud_key     = g_audit_key;
      aud_clordid = g_audit_clordid;
      aud_price   = g_audit_price;
      aud_qty     = g_audit_qty;
      aud_inst    = g_audit_inst;
      aud_flags   = g_audit_flags;
    end else if (kill_audit_pending) begin
      aud_fire = 1'b1;
      aud_code = 8'(HW_AUDIT_CODE_KILL_ASSERTED);
      aud_ts   = kill_audit_ts;
    end else if (kill_fire) begin
      aud_fire = 1'b1;
      aud_code = 8'(HW_AUDIT_CODE_KILL_ASSERTED);
    end else if (bank_fire) begin
      aud_fire    = 1'b1;
      aud_code    = 8'(HW_AUDIT_CODE_BANK_COMMIT);
      aud_key     = {16'd0, mmio_wdata[63:32], HAL_BANK_COMMIT_RULE};
      aud_clordid = last_mold_seq;    // C02: monotonic high watermark processed on old bank
      aud_price   = contig_mold_seq;  // C02: contiguous watermark for new bank lower bound
      aud_flags   = {7'd0, mmio_wdata[0]};
    end else if (wd_audit_pending) begin
      aud_fire = 1'b1;
      aud_code = 8'(HW_AUDIT_CODE_WATCHDOG_TRIP);
      aud_ts   = wd_audit_ts;
    end else if (wd_fire) begin
      aud_fire = 1'b1;
      aud_code = 8'(HW_AUDIT_CODE_WATCHDOG_TRIP);
      aud_ts   = now_ns + HAL_TICK_NS;
    end
  end

  always_comb begin
    aud.header.seq        = audit_seq + 64'd1;
    aud.header.ts_ns      = aud_ts;
    aud.header.type_      = 16'(EVENT_TYPE_HW_AUDIT);
    aud.header.flags      = 16'd0;
    aud.header.src_id     = HAL_AUDIT_SRC_ID;
    aud.header.schema_ver = SCHEMA_VERSION;
    aud.header.slot_count = 8'd1;
    aud.hw_ts_ns          = aud_ts;
    aud.trigger_rule_id   = aud_key;
    aud.client_order_id   = aud_clordid;
    aud.price_ticks       = aud_price;
    aud.qty               = aud_qty;
    aud.instrument_id     = aud_inst;
    aud.audit_code        = aud_code;
    aud.hw_flags          = aud_flags;
  end

  always_ff @(posedge clk) begin
    if (!rst_n) begin
      arm          <= 1'b0;
      kill         <= 1'b0;
      bank         <= 1'b0;
      bank_version <= '0;
      heartbeat    <= '0;
      quota_epoch  <= '0;
      violation    <= 1'b0;
      wd_timeout   <= HAL_WD_TIMEOUT_DEFAULT;
      wd_count     <= '0;
      wd_tripped   <= 1'b0;
      udp_port     <= ING_UDP_PORT_DEFAULT;
      now_ns       <= '0;
      fired_cnt    <= '0;
      blocked_cnt  <= '0;
      last_rx_ts   <= '0;
      audit_seq    <= '0;
      pkt_bank           <= 1'b0;
      last_mold_seq      <= '0;
      contig_mold_seq    <= '0;
      kill_audit_pending <= 1'b0;
      kill_audit_ts      <= '0;
      wd_audit_pending   <= 1'b0;
      wd_audit_ts        <= '0;
      audit_valid        <= 1'b0;
      audit_data         <= '0;
    end else begin
      // packet boundary: latch the bank for the whole packet
      if (sop) begin
        pkt_bank   <= bank;
        last_rx_ts <= now_ns;
      end
      if (seq_valid) begin
        // C02: monotonic high watermark + contiguous watermark (gaps keep contig pinned).
        if (seq_end > last_mold_seq) begin
          last_mold_seq <= seq_end;
        end
        if (seq_value <= contig_mold_seq + 64'd1 && seq_end > contig_mold_seq) begin
          contig_mold_seq <= seq_end;
        end
      end
      if (fired_pulse)   fired_cnt   <= fired_cnt + 64'd1;
      if (blocked_pulse) blocked_cnt <= blocked_cnt + 64'd1;

      if (mmio_acc && (!aligned || (in_rules && mmio_addr[10] == bank))) violation <= 1'b1;
      if (ctl_wr) begin
        case (mmio_addr)
          HAL_ADDR_ARM_KILL: begin
            if (new_arm && !arm) begin
              wd_tripped <= 1'b0;
              wd_count   <= '0;
            end
            arm  <= new_arm;
            kill <= new_kill;
          end
          HAL_ADDR_BANK_SELECT: begin
            bank         <= mmio_wdata[0];
            bank_version <= mmio_wdata[63:32];
          end
          HAL_ADDR_HEARTBEAT: begin
            heartbeat <= mmio_wdata;
            wd_count  <= '0;
          end
          HAL_ADDR_QUOTA_EPOCH: quota_epoch <= mmio_wdata;
          HAL_ADDR_WD_TIMEOUT:  wd_timeout  <= mmio_wdata[31:0];
          HAL_ADDR_TCP_SEQ:     ;  // owned by tx_template_patcher
          HAL_ADDR_UDP_PORT: begin
            // The parser listens for a new session; the watermarks belong to the one before.
            udp_port        <= mmio_wdata[15:0];
            last_mold_seq   <= '0;
            contig_mold_seq <= '0;
          end
          default:              violation   <= 1'b1;  // RO / unmapped
        endcase
      end

      if (tick_acc) begin
        now_ns <= now_ns + HAL_TICK_NS;
        if (!wd_clear) begin
          wd_count <= wd_next;
          if (wd_fire) wd_tripped <= 1'b1;
        end
      end

      // Pending audit latches when kill or watchdog trip collides with a gate audit on the same cycle.
      if (kill_fire && kill_aud_busy) begin
        kill_audit_pending <= 1'b1;
        kill_audit_ts      <= now_ns;
      end else if (kill_audit_pending && !g_audit_valid) begin
        kill_audit_pending <= 1'b0;
      end

      if (wd_fire && (wd_aud_busy || wd_audit_pending)) begin
        wd_audit_pending <= 1'b1;
        wd_audit_ts      <= now_ns + HAL_TICK_NS;
      end else if (wd_audit_pending && !wd_aud_busy) begin
        wd_audit_pending <= 1'b0;
      end

      audit_valid <= aud_fire;
      if (aud_fire) begin
        audit_seq  <= audit_seq + 64'd1;
        audit_data <= aud;
      end
    end
  end

  // ---------------- status image (HalControlRegisters, little-endian) ----------------
  wire [31:0] status_flags = {28'd0, violation, wd_tripped, kill, arm};
  assign status_regs = {
      256'd0,                    // 0x60 reserved[4]
      48'd0, udp_port,           // 0x58 cfg_udp_dst_port
      32'd0, seq_next,           // 0x50 cfg_tcp_seq_next
      32'd0, wd_timeout,         // 0x48 cfg_wd_timeout_ticks
      last_rx_ts,                // 0x40
      blocked_cnt,               // 0x38
      fired_cnt,                 // 0x30
      31'd0, bank,               // 0x2C hw_active_bank_ack
      status_flags,              // 0x28
      quota_epoch,               // 0x20
      heartbeat,                 // 0x18
      bank_version,              // 0x14
      31'd0, bank,               // 0x10
      31'd0, kill,               // 0x0C
      31'd0, arm,                // 0x08
      32'(HAL_SCHEMA_VER),       // 0x04
      32'(HAL_MAGIC)             // 0x00
  };

  /* verilator lint_off UNUSEDSIGNAL */
  wire unused_md = md_is_bid & md_is_ask;
  /* verilator lint_on UNUSEDSIGNAL */

endmodule
