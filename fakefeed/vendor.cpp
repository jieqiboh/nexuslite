// vendor.cpp: the fake vendor SDK. See vendor.hpp.
#include "vendor.hpp"

#include <chrono>
#include <cstdlib>
#include <thread>

namespace fakevendor {
namespace {

int64_t steady_ms() {
    using namespace std::chrono;
    return duration_cast<milliseconds>(steady_clock::now().time_since_epoch()).count();
}

int64_t wall_ms() {
    using namespace std::chrono;
    return duration_cast<milliseconds>(system_clock::now().time_since_epoch()).count();
}

double parse_number(const std::string& text) {
    if (text.empty()) return NAN;
    char* end = nullptr;
    double v = std::strtod(text.c_str(), &end);
    return (end && *end == '\0') ? v : NAN;
}

}  // namespace

Session::Session(Options opts)
    : tick_min_ms_(opts.tick_min_ms ? opts.tick_min_ms : 1000),
      tick_max_ms_(opts.tick_max_ms ? opts.tick_max_ms : 3000),
      quota_(opts.lookup_quota),
      rng_(opts.seed ? opts.seed : 0x9E3779B97F4A7C15ULL) {
    if (tick_max_ms_ < tick_min_ms_) throw Exception(Code::InvalidArg, "tick_max_ms < tick_min_ms");
    for (auto& i : opts.instruments) {
        double v = parse_number(i.value);
        insts_.push_back(Inst{std::move(i), v});
    }
    int64_t start = steady_ms();
    if (opts.die_after_ms) die_at_ = start + opts.die_after_ms;
    if (opts.stall_after_ms) stall_at_ = start + opts.stall_after_ms;
    push(EventType::SessionStatus, Code::Ok, 0, NAN, "SessionStarted");
}

void Session::checkAlive(int64_t now) {
    if (!down_ && die_at_ && now >= die_at_) down_ = true;
}

void Session::push(EventType type, Code status, uint64_t corr_id, double value, std::string text) {
    queue_.push_back(Event{type, status, corr_id, value, wall_ms(), std::move(text)});
}

long Session::findInst(const std::string& ticker, const std::string& field) const {
    for (size_t i = 0; i < insts_.size(); i++)
        if (insts_[i].src.ticker == ticker && insts_[i].src.field == field) return static_cast<long>(i);
    return -1;
}

long Session::findSub(uint64_t corr_id) const {
    for (size_t i = 0; i < subs_.size(); i++)
        if (subs_[i].corr_id == corr_id) return static_cast<long>(i);
    return -1;
}

uint64_t Session::rng() {  // xorshift64*
    uint64_t x = rng_;
    x ^= x >> 12;
    x ^= x << 25;
    x ^= x >> 27;
    rng_ = x;
    return x * 0x2545F4914F6CDD1DULL;
}

int64_t Session::nextInterval() {
    uint32_t span = tick_max_ms_ - tick_min_ms_;
    return tick_min_ms_ + (span ? static_cast<int64_t>(rng() % (span + 1)) : 0);
}

void Session::subscribe(uint64_t corr_id, const std::string& ticker, const std::string& field) {
    if (corr_id == 0) throw Exception(Code::InvalidArg, "corr_id 0 is reserved");
    checkAlive(steady_ms());
    if (down_) throw Exception(Code::SessionDown, "session terminated");
    if (findSub(corr_id) >= 0) throw Exception(Code::DuplicateId, "correlation id already in use");

    long idx = findInst(ticker, field);
    if (idx < 0) return push(EventType::SessionStatus, Code::UnknownSecurity, corr_id, NAN, "SubscriptionFailure");
    if (std::isnan(insts_[idx].value))
        return push(EventType::SessionStatus, Code::NotNumeric, corr_id, NAN, "SubscriptionFailure");

    // The first tick (the reference value) is due right away.
    subs_.push_back(Sub{corr_id, static_cast<size_t>(idx), insts_[idx].value, steady_ms(), false});
    push(EventType::SessionStatus, Code::Ok, corr_id, NAN, "SubscriptionStarted");
}

void Session::unsubscribe(uint64_t corr_id) {
    if (corr_id == 0) throw Exception(Code::InvalidArg, "corr_id 0 is reserved");
    checkAlive(steady_ms());
    if (down_) throw Exception(Code::SessionDown, "session terminated");
    long i = findSub(corr_id);
    if (i < 0) throw Exception(Code::NotFound, "correlation id not found");
    subs_.erase(subs_.begin() + i);
}

void Session::request(uint64_t corr_id, const std::string& ticker, const std::string& field) {
    if (corr_id == 0) throw Exception(Code::InvalidArg, "corr_id 0 is reserved");
    checkAlive(steady_ms());
    if (down_) throw Exception(Code::SessionDown, "session terminated");

    if (quota_ == 0) return push(EventType::Response, Code::QuotaExceeded, corr_id, NAN, "");
    if (quota_ > 0) quota_--;

    long idx = findInst(ticker, field);
    if (idx < 0) return push(EventType::Response, Code::UnknownSecurity, corr_id, NAN, "");
    push(EventType::Response, Code::Ok, corr_id, insts_[idx].value, insts_[idx].src.value);
}

Event Session::nextEvent(uint32_t timeout_ms) {
    const int64_t deadline = steady_ms() + timeout_ms;
    for (;;) {
        int64_t now = steady_ms();
        checkAlive(now);

        if (down_) {
            if (down_reported_) throw Exception(Code::SessionDown, "session terminated");
            down_reported_ = true;
            return Event{EventType::SessionStatus, Code::SessionDown, 0, NAN, wall_ms(), "SessionTerminated"};
        }

        if (!queue_.empty()) {
            Event ev = std::move(queue_.front());
            queue_.pop_front();
            return ev;
        }

        int64_t wake = deadline;
        if (die_at_ && die_at_ < wake) wake = die_at_;

        bool stalled = stall_at_ && now >= stall_at_;
        if (!stalled && !subs_.empty()) {
            Sub* due = &subs_[0];
            for (auto& s : subs_)
                if (s.next_due < due->next_due) due = &s;
            if (due->next_due <= now) {
                if (due->ticked) {
                    // Random walk: up to +/-0.5% of the reference level, 3 dp.
                    double unit = static_cast<double>(rng() >> 11) * (1.0 / 9007199254740992.0);
                    double step = (unit - 0.5) * 0.01 * std::fabs(insts_[due->inst].value);
                    due->value = std::round((due->value + step) * 1000.0) / 1000.0;
                }
                due->ticked = true;  // the first event carries the reference value
                due->next_due = now + nextInterval();
                return Event{EventType::SubscriptionData, Code::Ok, due->corr_id, due->value, wall_ms(), ""};
            }
            if (due->next_due < wake) wake = due->next_due;
            if (stall_at_ && stall_at_ < wake) wake = stall_at_;
        }

        if (now >= deadline) return Event{EventType::Timeout, Code::Ok, 0, NAN, wall_ms(), ""};
        std::this_thread::sleep_for(std::chrono::milliseconds(wake - now));
    }
}

}  // namespace fakevendor
