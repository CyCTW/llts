// common::LineWriter: whoever prints never waits for whoever should read.

#include "tests/test_framework.hpp"

#include <fcntl.h>
#include <signal.h>
#include <unistd.h>

#include <chrono>
#include <cstdio>
#include <string>
#include <thread>

#include "llts/common/line_writer.hpp"

using namespace llts;
using common::LineWriter;
using Clock = std::chrono::steady_clock;
using std::chrono::milliseconds;

namespace {

struct Pipe {
    int in{-1}, out{-1};  // read here, write there
    Pipe() {
        int fd[2];
        LLTS_EXPECT_EQ(::pipe(fd), 0);
        in = fd[0];
        out = fd[1];
        ::fcntl(in, F_SETFL, O_NONBLOCK);
    }
    ~Pipe() {
        if (in >= 0) {
            ::close(in);
        }
        // (`out` belongs to the writer, which never ends)
    }
    // As if nobody had read for long: not one byte more goes in. Returns how many are in it.
    std::size_t fill() const {
        std::size_t bytes = 0;
        const char x[1024]{};
        ::fcntl(out, F_SETFL, O_NONBLOCK);
        for (const std::size_t part : {sizeof(x), std::size_t{1}}) {
            while (::write(out, x, part) > 0) {
                bytes += part;
            }
        }
        ::fcntl(out, F_SETFL, 0);
        return bytes;
    }
    // Everything there is until nothing has come for a while.
    std::string read_all() const {
        std::string s;
        char b[4096];
        for (int idle = 0; idle < 100;) {
            const ssize_t n = ::read(in, b, sizeof(b));
            if (n > 0) {
                s.append(b, static_cast<std::size_t>(n));
                idle = 0;
            } else {
                ++idle;
                std::this_thread::sleep_for(milliseconds(2));
            }
        }
        return s;
    }
};

struct Seen {
    int lines{0};
    uint64_t missing{0};  // as said between them
};
Seen count(const std::string& got) {
    Seen s;
    for (std::size_t at = 0; at < got.size(); at = got.find('\n', at) + 1) {
        unsigned long long n = 0;
        if (std::sscanf(got.c_str() + at, "[%llu line(s) are missing here", &n) == 1) {
            s.missing += n;
        } else {
            ++s.lines;
        }
    }
    return s;
}

}  // namespace

LLTS_TEST(lines_arrive_whole_and_in_order) {
    const Pipe p;
    LineWriter& w = LineWriter::start(p.out, 64U << 10U);
    std::string want;
    for (int i = 0; i < 1000; ++i) {
        LLTS_EXPECT_TRUE(w.print("line %d", i));
        want += "line " + std::to_string(i) + "\n";
    }
    LLTS_EXPECT_EQ(p.read_all(), want);
    LLTS_EXPECT_TRUE(w.flush(milliseconds(1000)));
    LLTS_EXPECT_EQ(w.dropped(), 0ULL);
}

LLTS_TEST(nobody_reads_and_nobody_waits) {
    const Pipe p;
    const std::size_t before = p.fill();
    LineWriter& w = LineWriter::start(p.out, 8U << 10U);
    constexpr int kLines = 20'000;
    const auto t0 = Clock::now();
    int taken = 0;
    for (int i = 0; i < kLines; ++i) {
        taken += w.print("line %d of a node that has a lot to say", i) ? 1 : 0;
    }
    const auto took = std::chrono::duration_cast<milliseconds>(Clock::now() - t0).count();
    LLTS_EXPECT_LT(took, 2'000);
    LLTS_EXPECT_GT(w.dropped(), 10'000ULL);
    LLTS_EXPECT_EQ(w.dropped() + static_cast<uint64_t>(taken), static_cast<uint64_t>(kLines));
    LLTS_EXPECT_FALSE(w.flush(milliseconds(50)));  // comes back all the same
    // Read again: what was kept, then how many are missing, then new lines. The numbers add up.
    std::string got = p.read_all();
    LLTS_EXPECT_TRUE(w.print("back"));
    got += p.read_all();
    got.erase(0, before);
    const Seen seen = count(got);
    LLTS_EXPECT_EQ(seen.lines, taken + 1);
    LLTS_EXPECT_EQ(seen.missing, w.dropped());
    LLTS_EXPECT_TRUE(got.ends_with("back\n"));
}

LLTS_TEST(missing_lines_are_reported_at_the_end_too) {
    const Pipe p;
    LineWriter& w = LineWriter::start(p.out, 8U << 10U);
    int taken = 0;
    while (w.dropped() < 5) {
        taken += w.print("%0200d", 0) ? 1 : 0;
    }
    std::string got;
    std::thread reader([&] { got = p.read_all(); });
    LLTS_EXPECT_TRUE(w.flush(milliseconds(2000)));
    reader.join();
    // (Not always said at once: the first ones may be missing before the pipe is full.)
    LLTS_EXPECT_EQ(count(got).missing, 5ULL);
    LLTS_EXPECT_EQ(count(got).lines, taken);
}

LLTS_TEST(reader_that_is_gone) {
    (void)::signal(SIGPIPE, SIG_IGN);
    Pipe p;
    LineWriter& w = LineWriter::start(p.out, 8U << 10U);
    ::close(p.in);
    p.in = -1;
    for (int i = 0; i < 1000; ++i) {
        (void)w.print("line %d", i);
    }
    LLTS_EXPECT_TRUE(w.flush(milliseconds(1000)));
}

LLTS_TEST(long_lines_are_cut) {
    const Pipe p;
    LineWriter& w = LineWriter::start(p.out, 32U << 10U);
    LLTS_EXPECT_TRUE(w.print("%s", std::string(10'000, 'x').c_str()));
    const std::string got = p.read_all();
    LLTS_EXPECT_EQ(got.size(), LineWriter::kLongest);
    LLTS_EXPECT_EQ(got.back(), '\n');
}

LLTS_TEST_MAIN()
