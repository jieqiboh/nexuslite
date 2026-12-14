/*
 * fakefeed.h: the C ABI of the fake market data library.
 *
 * The library itself is a C++ SDK (vendor.hpp / vendor.cpp). shim.cpp is a
 * thin C++ layer that implements this header on top of it, so the Rust side
 * only ever binds plain C: an opaque session, async subscribe/request calls
 * keyed by a caller-chosen correlation id, and a blocking next_event(timeout)
 * pump. No C++ exception crosses this boundary; errors are return codes.
 * Events are heap-allocated by the library and must be released with
 * ff_free_event().
 *
 * Thread safety: a session is NOT thread-safe. It has no thread affinity,
 * so it may be moved between threads, but only one thread may call into
 * it at a time.
 */
#ifndef FAKEFEED_H
#define FAKEFEED_H

#include <stddef.h>
#include <stdint.h>

#ifdef __cplusplus
extern "C" {
#endif

/* Return codes. 0 is success, everything else is negative. */
#define FF_OK                    0
#define FF_ERR_INVALID_ARG      -1
#define FF_ERR_NO_MEMORY        -2
#define FF_ERR_SESSION_DOWN     -3
#define FF_ERR_UNKNOWN_SECURITY -4
#define FF_ERR_QUOTA_EXCEEDED   -5
#define FF_ERR_DUPLICATE_ID     -6
#define FF_ERR_NOT_FOUND        -7
#define FF_ERR_NOT_NUMERIC      -8

/* Event types. */
#define FF_EVT_SUBSCRIPTION_DATA 1
#define FF_EVT_RESPONSE          2
#define FF_EVT_SESSION_STATUS    3
#define FF_EVT_TIMEOUT           4

typedef struct ff_session ff_session;

/* One reference value the fake terminal knows about. Copied by ff_init. */
typedef struct ff_instrument {
    const char *ticker;
    const char *field;
    const char *value; /* text; numeric fields parse with strtod */
} ff_instrument;

typedef struct ff_options {
    const ff_instrument *instruments;
    size_t n_instruments;
    uint32_t tick_min_ms;      /* 0 means default 1000 */
    uint32_t tick_max_ms;      /* 0 means default 3000 */
    uint32_t die_after_ms;     /* 0 means never: session terminates after this */
    uint32_t stall_after_ms;   /* 0 means never: ticks stop, session stays up */
    int32_t  lookup_quota;     /* <0 means unlimited */
    uint64_t seed;             /* 0 means a fixed default seed */
} ff_options;

typedef struct ff_event {
    int32_t  type;     /* FF_EVT_* */
    int32_t  status;   /* FF_OK or FF_ERR_* for failed responses/status */
    uint64_t corr_id;  /* 0 for session-wide status and timeouts */
    double   value;    /* numeric payload, NaN when not numeric */
    int64_t  ts_ms;    /* source timestamp, unix epoch milliseconds */
    char    *text;     /* heap string or NULL; freed by ff_free_event */
} ff_event;

/* Create a session. On success *out owns a session; release with ff_terminate. */
int ff_init(const ff_options *opts, ff_session **out);

/* Start streaming ticker/field under corr_id. Unknown securities are reported
 * asynchronously as a SESSION_STATUS event carrying the corr_id. */
int ff_subscribe(ff_session *s, uint64_t corr_id, const char *ticker, const char *field);

int ff_unsubscribe(ff_session *s, uint64_t corr_id);

/* One-shot reference lookup. Result arrives as a RESPONSE event. */
int ff_request(ff_session *s, uint64_t corr_id, const char *ticker, const char *field);

/* Block up to timeout_ms for the next event. On FF_OK, *out is a new event
 * (possibly FF_EVT_TIMEOUT) that the caller must pass to ff_free_event. */
int ff_next_event(ff_session *s, uint32_t timeout_ms, ff_event **out);

void ff_free_event(ff_event *ev);

/* Stop the session and free everything it owns. NULL is a no-op. */
void ff_terminate(ff_session *s);

/* Static description of a return code. Never free the result. */
const char *ff_error_text(int code);

#ifdef __cplusplus
}
#endif

#endif /* FAKEFEED_H */
