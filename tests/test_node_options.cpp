// What is wrong on the command line of llts_node is refused, and the message names it. Nothing starts.

#include "tests/test_framework.hpp"

#include <cstdio>
#include <cstdlib>
#include <string>
#include <vector>

#include "llts/common/args.hpp"
#include "tests/proc_util.hpp"

using namespace llts;
using common::Args;
using common::parse_number;

namespace {

struct Line {  // argv
    std::vector<std::string> words;
    std::vector<char*> argv;
    explicit Line(std::vector<std::string> w) : words(std::move(w)) {
        for (std::string& s : words) {
            argv.push_back(s.data());
        }
    }
    Args args() { return Args(static_cast<int>(argv.size()), argv.data(), 0); }
};

// Reads --rate (0 to 10), --name and --fast; the error, or "".
std::string read(const std::vector<std::string>& words, uint32_t* rate = nullptr) {
    Line line(words);
    Args a = line.args();
    uint32_t r = 0;
    std::string name;
    bool fast = false;
    while (a.next()) {
        if (a.number("--rate", r, 0U, 10U) || a.text("--name", name) || a.flag("--fast", fast)) {
            continue;
        }
        a.unknown();
    }
    if (rate != nullptr) {
        *rate = r;
    }
    return a.error();
}

struct Ran {
    int rc{-1};
    std::string said;
};
Ran run(const std::string& line) {
    // (An option that is taken after all would start a node: a short one, in the directory of this test.)
    const std::string cmd = std::string(LLTS_NODE_PATH) + " " + line + " 2>&1";
    Ran r;
    std::FILE* p = ::popen(cmd.c_str(), "r");
    char buf[512];
    while (p != nullptr && std::fgets(buf, sizeof(buf), p) != nullptr) {
        r.said += buf;
    }
    const int st = p != nullptr ? ::pclose(p) : -1;
    r.rc = WIFEXITED(st) ? WEXITSTATUS(st) : -1;
    return r;
}
void expect_refused(const std::string& line, const std::string& names) {
    const Ran r = run(line);
    const bool ok = r.rc == 1 && r.said.find(names) != std::string::npos;
    if (!ok) {
        std::printf("  llts_node %s: exit %d, \"%s\" (expected 1 and \"%s\")\n", line.c_str(), r.rc, r.said.substr(0, 300).c_str(),
                    names.c_str());
    }
    LLTS_EXPECT_TRUE(ok);
}

}  // namespace

LLTS_TEST(numbers_are_the_whole_text_and_in_range) {
    uint32_t n = 7;
    for (const char* bad : {"", " 5", "5 ", "+5", "-5", "5x", "x5", "5.0", "1e3", "0x5", "4294967296", "99999999999999999999", "101"}) {
        LLTS_EXPECT_FALSE(parse_number<uint32_t>(bad, n, 0U, 100U));
    }
    LLTS_EXPECT_EQ(n, 7U);  // untouched
    LLTS_EXPECT_TRUE(parse_number<uint32_t>("100", n, 0U, 100U) && n == 100U);
    int64_t i = 0;
    LLTS_EXPECT_TRUE(parse_number<int64_t>("-17", i, -20, 20) && i == -17);
    LLTS_EXPECT_TRUE(parse_number<uint32_t>("ff", n, 0U, 255U, 16) && n == 255U);
}

LLTS_TEST(errors_name_the_option) {
    uint32_t rate = 0;
    LLTS_EXPECT_EQ(read({"--rate", "5", "--fast", "--name", "a b"}, &rate), std::string());
    LLTS_EXPECT_EQ(rate, 5U);
    LLTS_EXPECT_EQ(read({"--rat", "5"}), std::string("unknown option --rat"));
    LLTS_EXPECT_EQ(read({"--rate"}), std::string("--rate needs a value"));
    LLTS_EXPECT_EQ(read({"--rate", "--fast"}), std::string("--rate needs a value"));
    LLTS_EXPECT_EQ(read({"--name", ""}), std::string("--name needs a value"));
    LLTS_EXPECT_EQ(read({"--rate", "5", "6"}), std::string("unexpected argument '6'"));
    LLTS_EXPECT_EQ(read({"--rate", "11"}), std::string("--rate '11': expected a whole number, 0 to 10"));
    LLTS_EXPECT_EQ(read({"--rate", "5", "--rate", "6"}), std::string("--rate is given twice, as '5' and '6'"));
    LLTS_EXPECT_EQ(read({"--rate", "5", "--rate", "5"}), std::string());  // twice the same is no contradiction
    LLTS_EXPECT_EQ(read({"--bad", "--worse"}), std::string("unknown option --bad"));  // the first one
}

LLTS_TEST(supervisor_refuses_to_start) {
    const std::string run = "supervisor --duration-ms 1 --run-dir " + test::Leftovers::get().run_dir("refused") + " ";
    for (const auto& [options, names] : std::vector<std::pair<std::string, std::string>>{
             {"--max-los-ticks 50", "--max-los-ticks"},
             {"--reject-breaker", "--reject-breaker needs a value"},
             {"--reject-breaker --spin", "--reject-breaker needs a value"},
             {"--reject-breaker 2o", "--reject-breaker '2o'"},
             {"--max-loss-ticks -5", "--max-loss-ticks '-5'"},
             {"--strategy-leash-ms 0", "--strategy-leash-ms '0'"},
             {"--ouch-silence-ms 1999", "--ouch-silence-ms '1999'"},
             {"--pause-limit-ms 19", "--pause-limit-ms '19'"},
             {"--pause-limit-ms 0 --pause-limit-ms 20", "--pause-limit-ms is given twice"},
             {"--jtp-slots 1000", "--jtp-slots '1000'"},
             {"--tag 1000000", "--tag '1000000'"},
             {"--tag xyz", "--tag 'xyz'"},
             {"--duration-ms 2", "--duration-ms is given twice"},
             {"--strategy 0=demo --strategy 0=join_touch_mm", "--strategy 0 is given twice"},
             {"--strategy 0=nobody", "--strategy '0=nobody'"},
             {"--strategy 2=demo", "--strategy '2=demo'"},
             {"--strategy demo", "--strategy 'demo'"},
             {"--strategy-rate 5 --strategy-rate 6", "--strategy-rate is given twice"},
             {"--strategy-rate 0=5:0", "--strategy-rate '0=5:0'"},
             {"--strategy-rate 0=5x", "--strategy-rate '0=5x'"},
             {"--hw-rule sel:le:49990:20:5", "--hw-rule 'sel:"},      // it was a buy rule before
             {"--hw-rule buy:le:49990:20:5x", "--hw-rule 'buy:"},
             {"--hw-rule buy:le:49990:20:21", "--hw-rule 'buy:"},
             {"5000", "unexpected argument '5000'"},
         }) {
        expect_refused(run + options, names);
    }
}

// No node has this tag: a command that is taken ends with 2.
LLTS_TEST(ctl_refuses_before_it_looks_for_the_node) {
    for (const auto& [line, names] : std::vector<std::pair<std::string, std::string>>{
             {"zz status", "'zz'"},
             {"fffff0 statsu", "'statsu'"},
             {"fffff0 kill --strategy 1x", "--strategy '1x'"},
             {"fffff0 kill --strategy 4", "--strategy '4'"},
             {"fffff0 kill --strategy", "--strategy needs a value"},
             {"fffff0 kill --strategy 0 --strategy 1", "--strategy is given twice"},
             {"fffff0 kill --strategy 1 --instrument 1", "--strategy and --instrument"},
             {"fffff0 kill --instrument 2", "--instrument '2'"},
             {"fffff0 estop --strategy 1", "estop takes no --strategy"},
             {"fffff0 kill 1", "unexpected argument '1'"},
             {"fffff0 reconcile", "reconcile ''"},
             {"fffff0 reconcile 2", "reconcile '2'"},
             {"fffff0 accept-diff OUCH 1x", "accept-diff '1x'"},
             {"fffff0 accept-diff OUCH", "accept-diff ''"},
             {"fffff0 reset-seq OUCH", "OUCH"},
             {"fffff0 arm --force", "arm takes no --force"},
             {"fffff0 status --timeout-ms 0", "--timeout-ms '0'"},
         }) {
        expect_refused("ctl " + line, names);
    }
    for (const char* line : {"status", "stop --operator 7", "reconcile FIX", "reconcile 1", "accept-diff FIX -17",
                             "accept-diff FIX +17", "kill --strategy 3", "reset-seq FIX --force"}) {
        LLTS_EXPECT_EQ(run(std::string("ctl fffff0 ") + line).rc, 2);
    }
}

LLTS_TEST(other_commands_refuse_too) {
    expect_refused("replay", "replay: which capture?");
    expect_refused("replay /nowhere more", "unexpected argument 'more'");
    expect_refused("strategies --all", "unexpected argument '--all'");
    expect_refused("hw-sim", "hw-sim: expected the prefix");
    expect_refused("worker 99 0 /nowhere", "'99' is no slot");
    LLTS_EXPECT_EQ(run("supervise").rc, 1);
}

LLTS_TEST_MAIN()
