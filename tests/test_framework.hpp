#pragma once

#include <cmath>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <string>
#include <string_view>
#include <vector>

#include "tests/leftovers.hpp"

namespace llts::test {

struct TestCase {
    const char* name;
    void (*fn)();
};

inline std::vector<TestCase>& registry() {
    static std::vector<TestCase> cases;
    return cases;
}

struct Registrar {
    Registrar(const char* name, void (*fn)()) {
        registry().push_back(TestCase{name, fn});
    }
};

inline int& failure_count() {
    static int failures = 0;
    return failures;
}

inline int& assertion_count() {
    static int asserts = 0;
    return asserts;
}

inline void record_failure(const char* file, int line, const char* expr, const char* msg = nullptr) {
    ++failure_count();
    if (msg != nullptr && msg[0] != '\0') {
        std::fprintf(stderr, "  [FAIL] %s:%d: %s (%s)\n", file, line, expr, msg);
    } else {
        std::fprintf(stderr, "  [FAIL] %s:%d: %s\n", file, line, expr);
    }
}

inline int run_all(int argc, char** argv) {
    std::string_view filter;
    if (argc > 1 && argv[1] != nullptr) {
        filter = argv[1];
    }

    Leftovers::nodes_follow_me();
    int passed = 0;
    int failed = 0;
    for (const auto& tc : registry()) {
        if (!filter.empty() && std::string_view(tc.name).find(filter) == std::string_view::npos) {
            continue;
        }
        const int before = failure_count();
        std::printf("[ RUN  ] %s\n", tc.name);
        std::fflush(stdout);
        tc.fn();
        if (failure_count() == before) {
            ++passed;
            std::printf("[  OK  ] %s\n", tc.name);
        } else {
            ++failed;
            std::printf("[FAILED] %s\n", tc.name);
        }
        std::fflush(stdout);
    }

    std::printf("\nSummary: %d passed, %d failed (%d assertions)\n",
                passed, failed, assertion_count());
    Leftovers::get().finish(failed == 0);
    return failed == 0 ? 0 : 1;
}

}  // namespace llts::test

#define LLTS_TEST(name)                                                              \
    static void llts_test_fn_##name();                                               \
    static ::llts::test::Registrar llts_test_reg_##name(#name, &llts_test_fn_##name); \
    static void llts_test_fn_##name()

#define LLTS_EXPECT_TRUE(cond)                                                 \
    do {                                                                       \
        ++::llts::test::assertion_count();                                     \
        if (!(cond)) {                                                         \
            ::llts::test::record_failure(__FILE__, __LINE__, #cond);           \
        }                                                                      \
    } while (0)

#define LLTS_EXPECT_FALSE(cond) LLTS_EXPECT_TRUE(!(cond))

#define LLTS_EXPECT_EQ(lhs, rhs)                                               \
    do {                                                                       \
        ++::llts::test::assertion_count();                                     \
        const auto llts_lhs_ = (lhs);                                          \
        const auto llts_rhs_ = (rhs);                                          \
        if (!(llts_lhs_ == llts_rhs_)) {                                       \
            ::llts::test::record_failure(__FILE__, __LINE__, #lhs " == " #rhs); \
        }                                                                      \
    } while (0)

#define LLTS_EXPECT_NE(lhs, rhs)                                               \
    do {                                                                       \
        ++::llts::test::assertion_count();                                     \
        const auto llts_lhs_ = (lhs);                                          \
        const auto llts_rhs_ = (rhs);                                          \
        if (!(llts_lhs_ != llts_rhs_)) {                                       \
            ::llts::test::record_failure(__FILE__, __LINE__, #lhs " != " #rhs); \
        }                                                                      \
    } while (0)

#define LLTS_EXPECT_LT(lhs, rhs)                                               \
    do {                                                                       \
        ++::llts::test::assertion_count();                                     \
        if (!((lhs) < (rhs))) {                                                \
            ::llts::test::record_failure(__FILE__, __LINE__, #lhs " < " #rhs); \
        }                                                                      \
    } while (0)

#define LLTS_EXPECT_LE(lhs, rhs)                                               \
    do {                                                                       \
        ++::llts::test::assertion_count();                                     \
        if (!((lhs) <= (rhs))) {                                               \
            ::llts::test::record_failure(__FILE__, __LINE__, #lhs " <= " #rhs); \
        }                                                                      \
    } while (0)

#define LLTS_EXPECT_GT(lhs, rhs)                                               \
    do {                                                                       \
        ++::llts::test::assertion_count();                                     \
        if (!((lhs) > (rhs))) {                                                \
            ::llts::test::record_failure(__FILE__, __LINE__, #lhs " > " #rhs); \
        }                                                                      \
    } while (0)

#define LLTS_EXPECT_GE(lhs, rhs)                                               \
    do {                                                                       \
        ++::llts::test::assertion_count();                                     \
        if (!((lhs) >= (rhs))) {                                               \
            ::llts::test::record_failure(__FILE__, __LINE__, #lhs " >= " #rhs); \
        }                                                                      \
    } while (0)

#define LLTS_REQUIRE(cond)                                                     \
    do {                                                                       \
        ++::llts::test::assertion_count();                                     \
        if (!(cond)) {                                                         \
            ::llts::test::record_failure(__FILE__, __LINE__, #cond, "FATAL");  \
            return;                                                            \
        }                                                                      \
    } while (0)

#define LLTS_TEST_MAIN()                                                       \
    int main(int argc, char** argv) {                                          \
        return ::llts::test::run_all(argc, argv);                              \
    }
