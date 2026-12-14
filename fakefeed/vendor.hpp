// vendor.hpp: the fake market data vendor SDK (C++).
//
// Stands in for a real vendor C++ API: a Session object, subscriptions and
// one-shot requests keyed by correlation ids, a pull-based nextEvent() and
// errors reported as exceptions. Rust never sees this header; it talks to
// the C ABI in fakefeed.h, implemented by the thin shim in shim.cpp.
//
// A Session is not thread-safe: one thread must own it.
#pragma once

#include <cmath>
#include <cstdint>
#include <deque>
#include <stdexcept>
#include <string>
#include <vector>

namespace fakevendor {

enum class EventType : int32_t { SubscriptionData = 1, Response = 2, SessionStatus = 3, Timeout = 4 };

enum class Code : int32_t {
    Ok = 0,
    InvalidArg = -1,
    NoMemory = -2,
    SessionDown = -3,
    UnknownSecurity = -4,
    QuotaExceeded = -5,
    DuplicateId = -6,
    NotFound = -7,
    NotNumeric = -8,
};

class Exception : public std::runtime_error {
public:
    Exception(Code code, const std::string& what) : std::runtime_error(what), code_(code) {}
    Code code() const { return code_; }

private:
    Code code_;
};

struct Instrument {
    std::string ticker, field, value;  // value is text; numeric fields parse as double
};

struct Options {
    std::vector<Instrument> instruments;
    uint32_t tick_min_ms = 1000;
    uint32_t tick_max_ms = 3000;
    uint32_t die_after_ms = 0;    // 0 = never: the session terminates after this
    uint32_t stall_after_ms = 0;  // 0 = never: ticks stop, the session stays up
    int32_t lookup_quota = -1;    // <0 = unlimited
    uint64_t seed = 0;            // 0 = a fixed default seed
};

struct Event {
    EventType type = EventType::Timeout;
    Code status = Code::Ok;
    uint64_t corr_id = 0;   // 0 for session-wide status and timeouts
    double value = NAN;     // numeric payload, NaN when not numeric
    int64_t ts_ms = 0;      // source timestamp, unix epoch ms
    std::string text;       // status name or reference text; may be empty
};

class Session {
public:
    explicit Session(Options opts);  // throws Exception(InvalidArg)

    // Start streaming ticker/field. Unknown or non-numeric securities are
    // reported asynchronously as a SessionStatus event with an error status.
    void subscribe(uint64_t corr_id, const std::string& ticker, const std::string& field);
    void unsubscribe(uint64_t corr_id);
    // One-shot reference lookup; the result arrives as a Response event.
    void request(uint64_t corr_id, const std::string& ticker, const std::string& field);
    // Block up to timeout_ms. Returns a Timeout event if nothing happened.
    // After the session dies it returns one SessionTerminated event, then throws.
    Event nextEvent(uint32_t timeout_ms);

private:
    struct Inst {
        Instrument src;
        double value;  // NaN when not numeric
    };
    struct Sub {
        uint64_t corr_id;
        size_t inst;
        double value;
        int64_t next_due;  // steady-clock ms
        bool ticked;
    };

    void checkAlive(int64_t now);
    void push(EventType type, Code status, uint64_t corr_id, double value, std::string text);
    long findInst(const std::string& ticker, const std::string& field) const;
    long findSub(uint64_t corr_id) const;
    uint64_t rng();
    int64_t nextInterval();

    std::vector<Inst> insts_;
    std::vector<Sub> subs_;
    std::deque<Event> queue_;
    uint32_t tick_min_ms_, tick_max_ms_;
    int64_t die_at_ = 0, stall_at_ = 0;  // steady-clock ms, 0 = never
    int32_t quota_;
    uint64_t rng_;
    bool down_ = false, down_reported_ = false;
};

}  // namespace fakevendor
