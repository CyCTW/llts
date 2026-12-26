#pragma once

// Command line options, read strictly: an option nobody knows, a missing value, a value that is no number
// or out of range, and the same option twice with different values are errors that name the option.
//
//   Args a(argc, argv, 2);
//   while (a.next()) {
//       if (a.flag("--spin", spin) || a.number("--duration-ms", ms, 0, kMost)) {
//           continue;
//       }
//       a.unknown();
//   }
//   if (!a.ok()) { print a.error() and leave }

#include <charconv>
#include <cstdint>
#include <map>
#include <string>
#include <string_view>
#include <system_error>
#include <type_traits>
#include <utility>

namespace llts::common {

// The whole text is one number between least and most. No sign for unsigned types, no blanks.
template <typename T>
[[nodiscard]] bool parse_number(std::string_view text, T& out, T least, T most, int base = 10) noexcept {
    T n{};
    const char* end = text.data() + text.size();
    const auto [at, ec] = std::from_chars(text.data(), end, n, base);
    if (ec != std::errc{} || at != end || n < least || n > most) {
        return false;
    }
    out = n;
    return true;
}

class Args {
public:
    Args(int argc, char** argv, int first) : argc_(argc), argv_(argv), at_(first) {}

    // The next option; false at the end and after an error.
    bool next() {
        if (!ok() || at_ >= argc_) {
            return false;
        }
        name_ = argv_[at_++];
        return true;
    }
    [[nodiscard]] bool ok() const noexcept { return error_.empty(); }
    [[nodiscard]] const std::string& error() const noexcept { return error_; }
    [[nodiscard]] const std::string& name() const noexcept { return name_; }
    [[nodiscard]] bool given(const std::string& key) const { return seen_.contains(key); }

    // Each of these is true if the current option is `name`, whether or not its value is any good.
    bool flag(std::string_view name, bool& out) {
        if (name_ != name) {
            return false;
        }
        out = true;
        return true;
    }
    bool text(std::string_view name, std::string& out) {
        if (name_ != name) {
            return false;
        }
        if (std::string v; take(v) && once(name_, v)) {
            out = v;
        }
        return true;
    }
    template <typename T>
    bool number(std::string_view name, T& out, std::type_identity_t<T> least, std::type_identity_t<T> most, int base = 10) {
        if (name_ != name) {
            return false;
        }
        std::string v;
        if (!take(v)) {
            return true;
        }
        if (T n{}; !parse_number<T>(v, n, least, most, base)) {
            const auto text = [base](T x) {
                char digits[24];
                return std::string(digits, std::to_chars(digits, digits + sizeof(digits), x, base).ptr);
            };
            bad(v, least == most ? text(least)
                                 : std::string(base == 16 ? "a hexadecimal" : "a whole") + " number, " + text(least) + " to " + text(most));
        } else if (once(name_, v)) {
            out = n;
        }
        return true;
    }
    // For values with a form of their own: the value of the current option, or false and an error.
    bool take(std::string& v) {
        if (at_ >= argc_ || std::string_view(argv_[at_]).starts_with("--") || *argv_[at_] == '\0') {
            return fail(name_ + " needs a value");
        }
        v = argv_[at_++];
        return true;
    }
    // `key`: what the value is for, e.g. "--strategy 0". False (an error) if it had another value before.
    bool once(const std::string& key, const std::string& v) {
        const auto [it, first] = seen_.emplace(key, v);
        return first || it->second == v || fail(key + " is given twice, as '" + it->second + "' and '" + v + "'");
    }
    bool bad(const std::string& v, const std::string& wanted) { return fail(name_ + " '" + v + "': expected " + wanted); }
    bool unknown() {
        return fail(name_.starts_with("--") ? "unknown option " + name_ : "unexpected argument '" + name_ + "'");
    }
    bool fail(std::string why) {
        if (error_.empty()) {
            error_ = std::move(why);
        }
        return false;
    }

private:
    int argc_;
    char** argv_;
    int at_;
    std::string name_, error_;
    std::map<std::string, std::string> seen_;
};

}  // namespace llts::common
