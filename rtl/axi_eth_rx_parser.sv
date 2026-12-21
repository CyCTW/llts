// axi_eth_rx_parser — cut-through Eth/IPv4/UDP/MoldUDP64/ITCH AddOrder field extractor.
//
// 64-bit AXI4-Stream, byte k of a beat on tdata[8k+7:8k]. The parser never back-pressures
// (tready is tied high by the top) and decides on the beat that carries byte 99 (beat 12) —
// it does not wait for the rest of the frame or the FCS (cut-through).
//
//   beat 1  bytes 12..13  ethertype == 0x0800
//   beat 2  byte  23      IPv4 protocol == 17 (UDP)
//   beat 4  bytes 36..37  UDP dst port == cfg_udp_port
//   beat 5  bytes 42..47  MoldUDP64 session[0..5]
//   beat 6  bytes 48..51  MoldUDP64 session[6..9], bytes 52..55 sequence[63:32]
//   beat 7  bytes 56..59  MoldUDP64 sequence[31:0], bytes 60..61 count -> seq_valid (validated channel/session)
//   beat 7  bytes 62..63  message length == 36
//   beat 8  byte  64      ITCH type == 'A'
//   beat 10 byte  83      side, bytes 84..87 shares
//   beat 11 bytes 88..91  instrument, bytes 92..95 price[63:32]
//   beat 12 bytes 96..99  price[31:0] -> md_valid on the next edge
module axi_eth_rx_parser (
    input  logic        clk,
    input  logic        rst_n,
    input  logic [63:0] s_tdata,
    input  logic [7:0]  s_tkeep,
    input  logic        s_tvalid,
    input  logic        s_tlast,
    input  logic [15:0] cfg_udp_port,
    input  logic        port_wr_en,
    output logic        sop,
    output logic        seq_valid,
    output logic [63:0] seq_value,
    output logic [15:0] seq_count,
    output logic        in_pkt,
    output logic        md_valid,
    output logic [31:0] md_instrument,
    output logic        md_is_bid,
    output logic        md_is_ask,
    output logic [31:0] md_shares,
    output logic [63:0] md_price
);

  logic [7:0]  beat;
  logic        ok;
  logic        session_latched;
  logic [79:0] expected_session;
  logic [47:0] sess_hi_q;
  logic [79:0] pkt_sess_q;
  logic [7:0]  side_q;
  logic [31:0] shares_q;
  logic [31:0] inst_q;
  logic [31:0] price_hi_q;
  logic [31:0] seq_hi_q;

  function automatic logic [7:0] lane(input logic [63:0] d, input int unsigned i);
    return d[8*i+:8];
  endfunction

  wire full = (s_tkeep == 8'hFF) && !s_tlast;
  wire [79:0] b6_sess   = {sess_hi_q, lane(s_tdata, 0), lane(s_tdata, 1), lane(s_tdata, 2), lane(s_tdata, 3)};
  wire [63:0] b7_mseq   = {seq_hi_q, lane(s_tdata, 0), lane(s_tdata, 1), lane(s_tdata, 2), lane(s_tdata, 3)};
  wire [15:0] b7_mcnt   = {lane(s_tdata, 4), lane(s_tdata, 5)};
  wire        b7_hdr_ok = ok && (s_tkeep[5:0] == 6'h3F) && (b7_mseq != 64'd0) &&
                          (b7_mcnt != 16'd0) && (b7_mcnt != 16'hFFFF);

  assign sop = s_tvalid && !in_pkt;

  always_ff @(posedge clk) begin
    if (!rst_n) begin
      in_pkt           <= 1'b0;
      beat             <= 8'd0;
      ok               <= 1'b0;
      session_latched  <= 1'b0;
      expected_session <= '0;
      sess_hi_q        <= '0;
      pkt_sess_q       <= '0;
      md_valid         <= 1'b0;
      side_q           <= 8'd0;
      shares_q         <= 32'd0;
      inst_q           <= 32'd0;
      price_hi_q       <= 32'd0;
      seq_hi_q         <= 32'd0;
      seq_valid        <= 1'b0;
      seq_value        <= 64'd0;
      seq_count        <= 16'd0;
      md_instrument    <= 32'd0;
      md_is_bid        <= 1'b0;
      md_is_ask        <= 1'b0;
      md_shares        <= 32'd0;
      md_price         <= 64'd0;
    end else begin
      md_valid  <= 1'b0;
      seq_valid <= 1'b0;
      if (port_wr_en) begin
        session_latched <= 1'b0;
      end
      if (s_tvalid) begin
        if (!in_pkt) begin
          ok     <= full;
          beat   <= 8'd1;
          in_pkt <= !s_tlast;
        end else begin
          if (beat != 8'hFF) beat <= beat + 8'd1;
          if (s_tlast) in_pkt <= 1'b0;
          case (beat)
            8'd1:  ok <= ok && full && ({lane(s_tdata, 4), lane(s_tdata, 5)} == 16'h0800);
            8'd2:  ok <= ok && full && (lane(s_tdata, 7) == 8'd17);
            8'd4:  ok <= ok && full && ({lane(s_tdata, 4), lane(s_tdata, 5)} == cfg_udp_port);
            8'd5: begin
              ok        <= ok && full;
              sess_hi_q <= {lane(s_tdata, 2), lane(s_tdata, 3), lane(s_tdata, 4),
                            lane(s_tdata, 5), lane(s_tdata, 6), lane(s_tdata, 7)};
            end
            8'd6: begin
              ok         <= ok && full && (!session_latched || (b6_sess == expected_session));
              pkt_sess_q <= b6_sess;
              seq_hi_q   <= {lane(s_tdata, 4), lane(s_tdata, 5), lane(s_tdata, 6), lane(s_tdata, 7)};
            end
            8'd7: begin
              // C02: only emit seq_valid after verifying Eth/IPv4/UDP/port, MoldUDP64 session,
              // complete header, and valid non-zero sequence & count.
              if (b7_hdr_ok) begin
                if (!session_latched) begin
                  session_latched  <= 1'b1;
                  expected_session <= pkt_sess_q;
                end
                seq_valid <= 1'b1;
                seq_value <= b7_mseq;
                seq_count <= b7_mcnt;
              end
              ok <= b7_hdr_ok && full && (b7_mcnt == 16'd1) &&
                    ({lane(s_tdata, 6), lane(s_tdata, 7)} == 16'd36);
            end
            8'd8:  ok <= ok && full && (lane(s_tdata, 0) == 8'h41);
            8'd10: begin
              ok       <= ok && full;
              side_q   <= lane(s_tdata, 3);
              shares_q <= {lane(s_tdata, 4), lane(s_tdata, 5), lane(s_tdata, 6), lane(s_tdata, 7)};
            end
            8'd11: begin
              ok         <= ok && full;
              inst_q     <= {lane(s_tdata, 0), lane(s_tdata, 1), lane(s_tdata, 2), lane(s_tdata, 3)};
              price_hi_q <= {lane(s_tdata, 4), lane(s_tdata, 5), lane(s_tdata, 6), lane(s_tdata, 7)};
            end
            8'd12: begin
              md_valid      <= ok && (s_tkeep[3:0] == 4'hF);
              md_instrument <= inst_q;
              md_is_bid     <= (side_q == 8'h42);
              md_is_ask     <= (side_q == 8'h53);
              md_shares     <= shares_q;
              md_price      <= {price_hi_q, lane(s_tdata, 0), lane(s_tdata, 1), lane(s_tdata, 2), lane(s_tdata, 3)};
            end
            default: ok <= ok && full;
          endcase
        end
      end
    end
  end

endmodule
