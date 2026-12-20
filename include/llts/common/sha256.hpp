#pragma once

#include <array>
#include <bit>
#include <cstddef>
#include <cstdint>
#include <cstring>

#include "llts/common/endian.hpp"

namespace llts::common {

// Zero-allocation, dependency-free FIPS 180-4 SHA-256 incremental hasher
// for bit-identical deterministic replay verification.
class Sha256 {
public:
    using Digest = std::array<uint8_t, 32>;

    Sha256() noexcept { reset(); }

    void reset() noexcept {
        state_ = {0x6a09e667U, 0xbb67ae85U, 0x3c6ef372U, 0xa54ff53aU,
                  0x510e527fU, 0x9b05688cU, 0x1f83d9abU, 0x5be0cd19U};
        buf_len_ = 0;
        total_bytes_ = 0;
    }

    void update(const uint8_t* data, std::size_t len) noexcept {
        if (len == 0 || data == nullptr) {
            return;
        }
        total_bytes_ += len;
        std::size_t offset = 0;

        if (buf_len_ > 0) {
            const std::size_t take = (len < (64U - buf_len_)) ? len : (64U - buf_len_);
            std::memcpy(buf_.data() + buf_len_, data, take);
            buf_len_ += take;
            offset += take;
            if (buf_len_ == 64U) {
                compress(buf_.data());
                buf_len_ = 0;
            }
        }

        while (offset + 64U <= len) {
            compress(data + offset);
            offset += 64U;
        }

        if (offset < len) {
            const std::size_t rem = len - offset;
            std::memcpy(buf_.data(), data + offset, rem);
            buf_len_ = rem;
        }
    }

    void update_u64(uint64_t v) noexcept {
        uint8_t raw[8];
        store_be64(raw, v);
        update(raw, sizeof(raw));
    }

    void update_i64(int64_t v) noexcept { update_u64(static_cast<uint64_t>(v)); }

    [[nodiscard]] Digest finalize() noexcept {
        const uint64_t total_bits = total_bytes_ * 8ULL;
        const uint8_t pad_one = 0x80U;
        update(&pad_one, 1);

        static constexpr uint8_t kZeros[64]{};
        if (buf_len_ > 56U) {
            update(kZeros, 64U - buf_len_);
        }
        if (buf_len_ < 56U) {
            update(kZeros, 56U - buf_len_);
        }

        uint8_t len_be[8];
        store_be64(len_be, total_bits);
        // Directly append length and compress without altering total_bytes_.
        std::memcpy(buf_.data() + 56, len_be, 8);
        compress(buf_.data());
        buf_len_ = 0;

        Digest out{};
        for (std::size_t i = 0; i < 8; ++i) {
            store_be32(out.data() + i * 4, state_[i]);
        }
        return out;
    }

    static void to_hex(const Digest& d, char out[65]) noexcept {
        static constexpr char kHex[] = "0123456789abcdef";
        for (std::size_t i = 0; i < 32; ++i) {
            out[i * 2] = kHex[(d[i] >> 4) & 0x0FU];
            out[i * 2 + 1] = kHex[d[i] & 0x0FU];
        }
        out[64] = '\0';
    }

private:
    void compress(const uint8_t block[64]) noexcept {
        static constexpr std::array<uint32_t, 64> kK = {
            0x428a2f98U, 0x71374491U, 0xb5c0fbcfU, 0xe9b5dba5U, 0x3956c25bU, 0x59f111f1U,
            0x923f82a4U, 0xab1c5ed5U, 0xd807aa98U, 0x12835b01U, 0x243185beU, 0x550c7dc3U,
            0x72be5d74U, 0x80deb1feU, 0x9bdc06a7U, 0xc19bf174U, 0xe49b69c1U, 0xefbe4786U,
            0x0fc19dc6U, 0x240ca1ccU, 0x2de92c6fU, 0x4a7484aaU, 0x5cb0a9dcU, 0x76f988daU,
            0x983e5152U, 0xa831c66dU, 0xb00327c8U, 0xbf597fc7U, 0xc6e00bf3U, 0xd5a79147U,
            0x06ca6351U, 0x14292967U, 0x27b70a85U, 0x2e1b2138U, 0x4d2c6dfcU, 0x53380d13U,
            0x650a7354U, 0x766a0abbU, 0x81c2c92eU, 0x92722c85U, 0xa2bfe8a1U, 0xa81a664bU,
            0xc24b8b70U, 0xc76c51a3U, 0xd192e819U, 0xd6990624U, 0xf40e3585U, 0x106aa070U,
            0x19a4c116U, 0x1e376c08U, 0x2748774cU, 0x34b0bcb5U, 0x391c0cb3U, 0x4ed8aa4aU,
            0x5b9cca4fU, 0x682e6ff3U, 0x748f82eeU, 0x78a5636fU, 0x84c87814U, 0x8cc70208U,
            0x90befffaU, 0xa4506cebU, 0xbef9a3f7U, 0xc67178f2U};

        uint32_t w[64];
        for (std::size_t i = 0; i < 16; ++i) {
            w[i] = load_be32(block + i * 4);
        }
        for (std::size_t i = 16; i < 64; ++i) {
            const uint32_t s0 = std::rotr(w[i - 15], 7) ^ std::rotr(w[i - 15], 18) ^ (w[i - 15] >> 3);
            const uint32_t s1 = std::rotr(w[i - 2], 17) ^ std::rotr(w[i - 2], 19) ^ (w[i - 2] >> 10);
            w[i] = w[i - 16] + s0 + w[i - 7] + s1;
        }

        uint32_t a = state_[0];
        uint32_t b = state_[1];
        uint32_t c = state_[2];
        uint32_t d = state_[3];
        uint32_t e = state_[4];
        uint32_t f = state_[5];
        uint32_t g = state_[6];
        uint32_t h = state_[7];

        for (std::size_t i = 0; i < 64; ++i) {
            const uint32_t S1 = std::rotr(e, 6) ^ std::rotr(e, 11) ^ std::rotr(e, 25);
            const uint32_t ch = (e & f) ^ ((~e) & g);
            const uint32_t temp1 = h + S1 + ch + kK[i] + w[i];
            const uint32_t S0 = std::rotr(a, 2) ^ std::rotr(a, 13) ^ std::rotr(a, 22);
            const uint32_t maj = (a & b) ^ (a & c) ^ (b & c);
            const uint32_t temp2 = S0 + maj;

            h = g;
            g = f;
            f = e;
            e = d + temp1;
            d = c;
            c = b;
            b = a;
            a = temp1 + temp2;
        }

        state_[0] += a;
        state_[1] += b;
        state_[2] += c;
        state_[3] += d;
        state_[4] += e;
        state_[5] += f;
        state_[6] += g;
        state_[7] += h;
    }

    std::array<uint32_t, 8> state_{};
    std::array<uint8_t, 64> buf_{};
    std::size_t buf_len_{0};
    uint64_t total_bytes_{0};
};

}  // namespace llts::common
