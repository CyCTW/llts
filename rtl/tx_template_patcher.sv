// tx_template_patcher — pre-built order frame -> patched AXI4-Stream TX.
//
// Template memory: 8 x 256 B (qword 0..1 = HalOrderTemplate header, 2..31 = frame bytes).
// On fire:
//   P1  latch the order, take the TCP seq, read header + base TCP checksum, compute the four
//       per-field ones-complement contributions (odd byte offsets -> swapped lanes)
//   P2  fold the RFC 1624 incremental checksum ~(~base + sum(fields)), start streaming
//   TX  one registered 64-bit beat per cycle; each byte lane is muxed between template byte,
//       ClOrdID, price, qty, TCP seq and TCP checksum by runtime offset (later field wins).
module tx_template_patcher
  import llts_pkg::*;
(
    input  logic        clk,
    input  logic        rst_n,
    // MMIO template write
    input  logic        wr_en,
    input  logic [2:0]  wr_tid,
    input  logic [4:0]  wr_q,
    input  logic [63:0] wr_data,
    // MMIO TCP sequence write
    input  logic        seq_wr_en,
    input  logic [31:0] seq_wr_data,
    output logic [31:0] seq_next,
    // header lookup for the gate (combinational)
    input  logic [15:0] chk_tid,
    output logic        chk_ok,
    // order release
    input  logic        fire_valid,
    input  logic [2:0]  fire_tid,
    input  logic [63:0] fire_clordid,
    input  logic [63:0] fire_price,
    input  logic [31:0] fire_qty,
    // AXI4-Stream TX (MAC assumed always ready)
    output logic [63:0] m_tdata,
    output logic [7:0]  m_tkeep,
    output logic        m_tvalid,
    output logic        m_tlast,
    output logic        busy
);

  logic [63:0] tmem [HAL_NUM_TEMPLATES][32];

  always_ff @(posedge clk) begin
    if (!rst_n) begin
      for (int t = 0; t < int'(HAL_NUM_TEMPLATES); t++) begin
        for (int q = 0; q < 32; q++) begin
          tmem[t][q] <= '0;
        end
      end
    end else if (wr_en) begin
      tmem[wr_tid][wr_q] <= wr_data;
    end
  end

  // ---------------- header helpers ----------------
  function automatic logic hdr_valid(input logic [15:0] flen);
    return (flen >= 16'(HAL_TEMPLATE_MIN_FRAME)) && (flen <= 16'(HAL_TEMPLATE_FRAME_BYTES));
  endfunction

  assign chk_ok = (chk_tid < 16'(HAL_NUM_TEMPLATES)) && hdr_valid(tmem[chk_tid[2:0]][0][31:16]);

  /* verilator lint_off UNUSEDSIGNAL */
  wire [15:0] unused_hdr = tmem[chk_tid[2:0]][0][15:0];  // template_id echo, informational
  /* verilator lint_on UNUSEDSIGNAL */

  function automatic logic [15:0] fold16(input logic [31:0] s);
    logic [31:0] x;
    x = {16'd0, s[15:0]} + {16'd0, s[31:16]};
    x = {16'd0, x[15:0]} + {16'd0, x[31:16]};
    return x[15:0];
  endfunction

  function automatic logic [15:0] contrib64(input logic [63:0] v, input logic odd);
    logic [31:0] s;
    logic [15:0] f;
    s = {16'd0, v[63:48]} + {16'd0, v[47:32]} + {16'd0, v[31:16]} + {16'd0, v[15:0]};
    f = fold16(s);
    return odd ? {f[7:0], f[15:8]} : f;
  endfunction

  function automatic logic [15:0] contrib32(input logic [31:0] v, input logic odd);
    logic [31:0] s;
    logic [15:0] f;
    s = {16'd0, v[31:16]} + {16'd0, v[15:0]};
    f = fold16(s);
    return odd ? {f[7:0], f[15:8]} : f;
  endfunction

  function automatic logic [7:0] tbyte(input logic [2:0] t, input logic [31:0] p);
    // frame byte p of template t (p < 240 guaranteed by caller)
    logic [63:0] q;
    q = tmem[t][5'(32'd2 + (p >> 3))];
    return q[8*p[2:0]+:8];
  endfunction

  // ---------------- P1 ----------------
  logic        p1_valid;
  logic [2:0]  p1_tid;
  logic [63:0] p1_clordid;
  logic [63:0] p1_price;
  logic [31:0] p1_qty;
  logic [31:0] p1_seq;
  logic [15:0] p1_flen;
  logic [15:0] p1_off_cl, p1_off_px, p1_off_qty, p1_off_seq, p1_flags;
  logic [15:0] p1_base;
  logic [15:0] p1_c_cl, p1_c_px, p1_c_qty, p1_c_seq;

  wire [63:0] f_q0 = tmem[fire_tid][0];
  wire [63:0] f_q1 = tmem[fire_tid][1];
  wire [31:0] f_seq_off = {16'd0, f_q1[31:16]};
  wire [31:0] f_cs_off = f_seq_off + 32'd12;
  wire        f_cs_in = (f_cs_off + 32'd1) < 32'(HAL_TEMPLATE_FRAME_BYTES);
  wire [15:0] f_base = f_cs_in ? {tbyte(fire_tid, f_cs_off), tbyte(fire_tid, f_cs_off + 32'd1)} : 16'd0;
  wire [31:0] f_payload = {16'd0, f_q0[31:16]} - (f_seq_off + 32'd16);

  /* verilator lint_off UNUSEDSIGNAL */
  wire [15:0] unused_ipcs = f_q1[47:32];  // ip_csum_offset: static IPv4 checksum, never patched
  wire [15:0] unused_f_tid = f_q0[15:0];
  /* verilator lint_on UNUSEDSIGNAL */

  always_ff @(posedge clk) begin
    if (!rst_n) begin
      p1_valid   <= 1'b0;
      p1_tid     <= '0;
      p1_clordid <= '0;
      p1_price   <= '0;
      p1_qty     <= '0;
      p1_seq     <= '0;
      p1_flen    <= '0;
      p1_off_cl  <= '0;
      p1_off_px  <= '0;
      p1_off_qty <= '0;
      p1_off_seq <= '0;
      p1_flags   <= '0;
      p1_base    <= '0;
      p1_c_cl    <= '0;
      p1_c_px    <= '0;
      p1_c_qty   <= '0;
      p1_c_seq   <= '0;
      seq_next   <= '0;
    end else begin
      p1_valid <= fire_valid;
      if (fire_valid) begin
        p1_tid     <= fire_tid;
        p1_clordid <= fire_clordid;
        p1_price   <= fire_price;
        p1_qty     <= fire_qty;
        p1_seq     <= seq_next;
        p1_flen    <= f_q0[31:16];
        p1_off_cl  <= f_q0[47:32];
        p1_off_px  <= f_q0[63:48];
        p1_off_qty <= f_q1[15:0];
        p1_off_seq <= f_q1[31:16];
        p1_flags   <= f_q1[63:48];
        p1_base    <= f_base;
        // parity of (offset - tcp_hdr_start); tcp_hdr_start = seq_off - 4 has seq_off's parity
        p1_c_cl    <= contrib64(fire_clordid, f_q0[32] ^ f_q1[16]);
        p1_c_px    <= contrib64(fire_price, f_q0[48] ^ f_q1[16]);
        p1_c_qty   <= contrib32(fire_qty, f_q1[0] ^ f_q1[16]);
        p1_c_seq   <= contrib32(seq_next, 1'b0);
        seq_next   <= seq_next + f_payload;
      end else if (seq_wr_en) begin
        seq_next <= seq_wr_data;
      end
    end
  end

  // ---------------- P2 ----------------
  logic        tx_active;
  logic [4:0]  tx_beat;
  logic [4:0]  tx_nbeats;
  logic [15:0] t_csum;
  logic [2:0]  t_tid;
  logic [63:0] t_clordid, t_price;
  logic [31:0] t_qty, t_seq;
  logic [15:0] t_flen, t_off_cl, t_off_px, t_off_qty, t_off_seq;
  logic        t_tcp;

  wire [31:0] p1_sum = {16'd0, ~p1_base} + {16'd0, p1_c_cl} + {16'd0, p1_c_px} + {16'd0, p1_c_qty} + {16'd0, p1_c_seq};
  wire [15:0] p1_csum = ~fold16(p1_sum);
  wire [15:0] p1_nbeats = (p1_flen + 16'd7) >> 3;

  /* verilator lint_off UNUSEDSIGNAL */
  wire [10:0] unused_nb = p1_nbeats[15:5];
  wire [14:0] unused_flags = p1_flags[15:1];
  /* verilator lint_on UNUSEDSIGNAL */

  // ---------------- TX beat formation ----------------
  logic [63:0] beat_data;
  logic [7:0]  beat_keep;

  function automatic logic in_field(input logic [31:0] p, input logic [31:0] off, input logic [31:0] n);
    return (p - off) < n;
  endfunction

  function automatic logic [7:0] be_byte64(input logic [63:0] v, input logic [2:0] idx);
    logic [2:0] k;
    k = 3'd7 - idx;
    return v[8*k+:8];
  endfunction

  function automatic logic [7:0] be_byte32(input logic [31:0] v, input logic [1:0] idx);
    logic [1:0] k;
    k = 2'd3 - idx;
    return v[8*k+:8];
  endfunction

  always_comb begin
    for (int l = 0; l < 8; l++) begin
      logic [31:0] p;
      logic [7:0]  b;
      p = {24'd0, 3'd0, tx_beat} * 32'd8 + 32'(l);
      b = tmem[t_tid][5'(32'd2 + {27'd0, tx_beat})][8*l+:8];
      if (in_field(p, {16'd0, t_off_cl}, 32'd8))  b = be_byte64(t_clordid, 3'(p - {16'd0, t_off_cl}));
      if (in_field(p, {16'd0, t_off_px}, 32'd8))  b = be_byte64(t_price, 3'(p - {16'd0, t_off_px}));
      if (in_field(p, {16'd0, t_off_qty}, 32'd4)) b = be_byte32(t_qty, 2'(p - {16'd0, t_off_qty}));
      if (t_tcp) begin
        if (in_field(p, {16'd0, t_off_seq}, 32'd4)) b = be_byte32(t_seq, 2'(p - {16'd0, t_off_seq}));
        if (in_field(p, {16'd0, t_off_seq} + 32'd12, 32'd2)) b = (p - {16'd0, t_off_seq} == 32'd12) ? t_csum[15:8] : t_csum[7:0];
      end
      beat_keep[l] = p < {16'd0, t_flen};
      beat_data[8*l+:8] = beat_keep[l] ? b : 8'd0;
    end
  end

  always_ff @(posedge clk) begin
    if (!rst_n) begin
      tx_active <= 1'b0;
      tx_beat   <= '0;
      tx_nbeats <= '0;
      t_csum    <= '0;
      t_tid     <= '0;
      t_clordid <= '0;
      t_price   <= '0;
      t_qty     <= '0;
      t_seq     <= '0;
      t_flen    <= '0;
      t_off_cl  <= '0;
      t_off_px  <= '0;
      t_off_qty <= '0;
      t_off_seq <= '0;
      t_tcp     <= 1'b0;
      m_tvalid  <= 1'b0;
      m_tdata   <= '0;
      m_tkeep   <= '0;
      m_tlast   <= 1'b0;
    end else begin
      m_tvalid <= 1'b0;
      m_tlast  <= 1'b0;
      if (tx_active) begin
        m_tvalid <= 1'b1;
        m_tdata  <= beat_data;
        m_tkeep  <= beat_keep;
        m_tlast  <= (tx_beat + 5'd1 == tx_nbeats);
        tx_beat  <= tx_beat + 5'd1;
        if (tx_beat + 5'd1 == tx_nbeats) tx_active <= 1'b0;
      end
      if (p1_valid) begin
        tx_active <= 1'b1;
        tx_beat   <= '0;
        tx_nbeats <= p1_nbeats[4:0];
        t_csum    <= p1_csum;
        t_tid     <= p1_tid;
        t_clordid <= p1_clordid;
        t_price   <= p1_price;
        t_qty     <= p1_qty;
        t_seq     <= p1_seq;
        t_flen    <= p1_flen;
        t_off_cl  <= p1_off_cl;
        t_off_px  <= p1_off_px;
        t_off_qty <= p1_off_qty;
        t_off_seq <= p1_off_seq;
        t_tcp     <= p1_flags[0];
      end
    end
  end

  assign busy = p1_valid || tx_active || m_tvalid;

endmodule
