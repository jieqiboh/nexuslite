// shim.cpp: the thin C++ FFI layer.
//
// Implements the C ABI in fakefeed.h on top of the C++ SDK in vendor.hpp,
// so Rust only ever sees plain C types. Its whole job:
//   - turn C strings and structs into C++ values and back,
//   - catch every C++ exception at the boundary and return an error code
//     (an exception must never unwind into Rust),
//   - hand events out as heap copies that the caller frees with
//     ff_free_event, so ownership across the boundary is explicit.
#include "fakefeed.h"

#include <cstdlib>
#include <cstring>
#include <new>

#include "vendor.hpp"

struct ff_session {
    fakevendor::Session inner;
};

namespace {

template <typename F>
int guarded(F&& f) {
    try {
        f();
        return FF_OK;
    } catch (const fakevendor::Exception& e) {
        return static_cast<int>(e.code());
    } catch (const std::bad_alloc&) {
        return FF_ERR_NO_MEMORY;
    } catch (...) {
        return FF_ERR_INVALID_ARG;
    }
}

char* dup_c(const std::string& s) {
    if (s.empty()) return nullptr;
    char* p = static_cast<char*>(std::malloc(s.size() + 1));
    if (!p) throw std::bad_alloc();
    std::memcpy(p, s.c_str(), s.size() + 1);
    return p;
}

}  // namespace

extern "C" {

const char* ff_error_text(int code) {
    switch (code) {
    case FF_OK:                   return "ok";
    case FF_ERR_INVALID_ARG:      return "invalid argument";
    case FF_ERR_NO_MEMORY:        return "out of memory";
    case FF_ERR_SESSION_DOWN:     return "session terminated";
    case FF_ERR_UNKNOWN_SECURITY: return "unknown security or field";
    case FF_ERR_QUOTA_EXCEEDED:   return "lookup quota exceeded";
    case FF_ERR_DUPLICATE_ID:     return "correlation id already in use";
    case FF_ERR_NOT_FOUND:        return "correlation id not found";
    case FF_ERR_NOT_NUMERIC:      return "field is not numeric and cannot stream";
    default:                      return "unknown error";
    }
}

int ff_init(const ff_options* opts, ff_session** out) {
    if (!opts || !out || (opts->n_instruments && !opts->instruments)) return FF_ERR_INVALID_ARG;
    *out = nullptr;
    return guarded([&] {
        fakevendor::Options o;
        for (size_t i = 0; i < opts->n_instruments; i++) {
            const ff_instrument& src = opts->instruments[i];
            if (!src.ticker || !src.field || !src.value) throw fakevendor::Exception(fakevendor::Code::InvalidArg, "null instrument field");
            o.instruments.push_back({src.ticker, src.field, src.value});
        }
        o.tick_min_ms = opts->tick_min_ms;
        o.tick_max_ms = opts->tick_max_ms;
        o.die_after_ms = opts->die_after_ms;
        o.stall_after_ms = opts->stall_after_ms;
        o.lookup_quota = opts->lookup_quota;
        o.seed = opts->seed;
        *out = new ff_session{fakevendor::Session(std::move(o))};
    });
}

int ff_subscribe(ff_session* s, uint64_t corr_id, const char* ticker, const char* field) {
    if (!s || !ticker || !field) return FF_ERR_INVALID_ARG;
    return guarded([&] { s->inner.subscribe(corr_id, ticker, field); });
}

int ff_unsubscribe(ff_session* s, uint64_t corr_id) {
    if (!s) return FF_ERR_INVALID_ARG;
    return guarded([&] { s->inner.unsubscribe(corr_id); });
}

int ff_request(ff_session* s, uint64_t corr_id, const char* ticker, const char* field) {
    if (!s || !ticker || !field) return FF_ERR_INVALID_ARG;
    return guarded([&] { s->inner.request(corr_id, ticker, field); });
}

int ff_next_event(ff_session* s, uint32_t timeout_ms, ff_event** out) {
    if (!s || !out) return FF_ERR_INVALID_ARG;
    *out = nullptr;
    return guarded([&] {
        fakevendor::Event e = s->inner.nextEvent(timeout_ms);
        auto* ev = static_cast<ff_event*>(std::malloc(sizeof(ff_event)));
        if (!ev) throw std::bad_alloc();
        ev->type = static_cast<int32_t>(e.type);
        ev->status = static_cast<int32_t>(e.status);
        ev->corr_id = e.corr_id;
        ev->value = e.value;
        ev->ts_ms = e.ts_ms;
        try {
            ev->text = dup_c(e.text);
        } catch (...) {
            std::free(ev);
            throw;
        }
        *out = ev;
    });
}

void ff_free_event(ff_event* ev) {
    if (!ev) return;
    std::free(ev->text);
    std::free(ev);
}

void ff_terminate(ff_session* s) {
    delete s;
}

}  // extern "C"
