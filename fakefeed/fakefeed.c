/* fakefeed.c: see fakefeed.h for the contract. */
#define _POSIX_C_SOURCE 200809L
#include "fakefeed.h"

#include <errno.h>
#include <math.h>
#include <stdlib.h>
#include <string.h>
#include <time.h>

typedef struct instrument {
    char  *ticker;
    char  *field;
    char  *text;
    double value;      /* NaN when not numeric */
} instrument;

typedef struct subscription {
    uint64_t corr_id;
    size_t   inst;       /* index into instruments */
    double   value;      /* current random-walk value */
    int64_t  next_due;   /* monotonic ms */
    int      ticked;     /* 0 until the first event has been sent */
} subscription;

typedef struct queued {
    ff_event ev;         /* text already heap-allocated (or NULL) */
} queued;

struct ff_session {
    instrument   *insts;
    size_t        n_insts;

    subscription *subs;
    size_t        n_subs, cap_subs;

    queued       *queue;   /* FIFO of pending async events */
    size_t        q_head, q_len, q_cap;

    uint32_t tick_min_ms, tick_max_ms;
    int64_t  start_ms;
    int64_t  die_at_ms;    /* monotonic, 0 = never */
    int64_t  stall_at_ms;  /* monotonic, 0 = never */
    int32_t  quota;        /* <0 unlimited */
    uint64_t rng;
    int      down;         /* 1 once terminated by die_after */
    int      down_reported;
};

/* ---------- small helpers ---------- */

static int64_t mono_ms(void) {
    struct timespec ts;
    clock_gettime(CLOCK_MONOTONIC, &ts);
    return (int64_t)ts.tv_sec * 1000 + ts.tv_nsec / 1000000;
}

static int64_t wall_ms(void) {
    struct timespec ts;
    clock_gettime(CLOCK_REALTIME, &ts);
    return (int64_t)ts.tv_sec * 1000 + ts.tv_nsec / 1000000;
}

static void sleep_ms(int64_t ms) {
    if (ms <= 0) return;
    struct timespec ts = { (time_t)(ms / 1000), (long)(ms % 1000) * 1000000L };
    while (nanosleep(&ts, &ts) == -1 && errno == EINTR) {}
}

static uint64_t rng_next(ff_session *s) { /* xorshift64* */
    uint64_t x = s->rng;
    x ^= x >> 12; x ^= x << 25; x ^= x >> 27;
    s->rng = x;
    return x * 0x2545F4914F6CDD1DULL;
}

static double rng_unit(ff_session *s) { /* [0,1) */
    return (double)(rng_next(s) >> 11) * (1.0 / 9007199254740992.0);
}

static char *dup_str(const char *src) {
    if (!src) return NULL;
    size_t n = strlen(src) + 1;
    char *p = malloc(n);
    if (p) memcpy(p, src, n);
    return p;
}

static double parse_number(const char *text) {
    if (!text || !*text) return NAN;
    char *end = NULL;
    double v = strtod(text, &end);
    return (end && *end == '\0') ? v : NAN;
}

static int64_t next_interval(ff_session *s) {
    uint32_t span = s->tick_max_ms - s->tick_min_ms;
    return s->tick_min_ms + (span ? (int64_t)(rng_next(s) % (span + 1)) : 0);
}

static long find_inst(const ff_session *s, const char *ticker, const char *field) {
    for (size_t i = 0; i < s->n_insts; i++)
        if (strcmp(s->insts[i].ticker, ticker) == 0 && strcmp(s->insts[i].field, field) == 0)
            return (long)i;
    return -1;
}

static long find_sub(const ff_session *s, uint64_t corr_id) {
    for (size_t i = 0; i < s->n_subs; i++)
        if (s->subs[i].corr_id == corr_id) return (long)i;
    return -1;
}

static int enqueue(ff_session *s, int32_t type, int32_t status, uint64_t corr_id,
                   double value, const char *text) {
    if (s->q_len == s->q_cap) {
        size_t ncap = s->q_cap ? s->q_cap * 2 : 16;
        queued *nq = malloc(ncap * sizeof *nq);
        if (!nq) return FF_ERR_NO_MEMORY;
        for (size_t i = 0; i < s->q_len; i++) nq[i] = s->queue[(s->q_head + i) % s->q_cap];
        free(s->queue);
        s->queue = nq; s->q_cap = ncap; s->q_head = 0;
    }
    char *t = NULL;
    if (text) { t = dup_str(text); if (!t) return FF_ERR_NO_MEMORY; }
    ff_event *ev = &s->queue[(s->q_head + s->q_len) % s->q_cap].ev;
    ev->type = type; ev->status = status; ev->corr_id = corr_id;
    ev->value = value; ev->ts_ms = wall_ms(); ev->text = t;
    s->q_len++;
    return FF_OK;
}

static int dequeue(ff_session *s, ff_event **out) {
    ff_event *ev = malloc(sizeof *ev);
    if (!ev) return FF_ERR_NO_MEMORY;
    *ev = s->queue[s->q_head].ev;      /* ownership of text moves to ev */
    s->q_head = (s->q_head + 1) % s->q_cap;
    s->q_len--;
    *out = ev;
    return FF_OK;
}

static int make_event(int32_t type, int32_t status, uint64_t corr_id, double value,
                      const char *text, ff_event **out) {
    ff_event *ev = malloc(sizeof *ev);
    if (!ev) return FF_ERR_NO_MEMORY;
    ev->type = type; ev->status = status; ev->corr_id = corr_id;
    ev->value = value; ev->ts_ms = wall_ms(); ev->text = NULL;
    if (text && !(ev->text = dup_str(text))) { free(ev); return FF_ERR_NO_MEMORY; }
    *out = ev;
    return FF_OK;
}

static void check_death(ff_session *s, int64_t now) {
    if (!s->down && s->die_at_ms && now >= s->die_at_ms) s->down = 1;
}

/* ---------- public API ---------- */

const char *ff_error_text(int code) {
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

int ff_init(const ff_options *opts, ff_session **out) {
    if (!opts || !out) return FF_ERR_INVALID_ARG;
    if (opts->n_instruments && !opts->instruments) return FF_ERR_INVALID_ARG;
    *out = NULL;

    ff_session *s = calloc(1, sizeof *s);
    if (!s) return FF_ERR_NO_MEMORY;

    s->tick_min_ms = opts->tick_min_ms ? opts->tick_min_ms : 1000;
    s->tick_max_ms = opts->tick_max_ms ? opts->tick_max_ms : 3000;
    if (s->tick_max_ms < s->tick_min_ms) { free(s); return FF_ERR_INVALID_ARG; }
    s->quota = opts->lookup_quota;
    s->rng = opts->seed ? opts->seed : 0x9E3779B97F4A7C15ULL;
    s->start_ms = mono_ms();
    s->die_at_ms = opts->die_after_ms ? s->start_ms + opts->die_after_ms : 0;
    s->stall_at_ms = opts->stall_after_ms ? s->start_ms + opts->stall_after_ms : 0;

    if (opts->n_instruments) {
        s->insts = calloc(opts->n_instruments, sizeof *s->insts);
        if (!s->insts) { free(s); return FF_ERR_NO_MEMORY; }
        for (size_t i = 0; i < opts->n_instruments; i++) {
            const ff_instrument *src = &opts->instruments[i];
            if (!src->ticker || !src->field || !src->value) { s->n_insts = i; ff_terminate(s); return FF_ERR_INVALID_ARG; }
            instrument *d = &s->insts[i];
            d->ticker = dup_str(src->ticker);
            d->field = dup_str(src->field);
            d->text = dup_str(src->value);
            s->n_insts = i + 1;
            if (!d->ticker || !d->field || !d->text) { ff_terminate(s); return FF_ERR_NO_MEMORY; }
            d->value = parse_number(src->value);
        }
    }

    int rc = enqueue(s, FF_EVT_SESSION_STATUS, FF_OK, 0, NAN, "SessionStarted");
    if (rc != FF_OK) { ff_terminate(s); return rc; }
    *out = s;
    return FF_OK;
}

int ff_subscribe(ff_session *s, uint64_t corr_id, const char *ticker, const char *field) {
    if (!s || !ticker || !field || corr_id == 0) return FF_ERR_INVALID_ARG;
    check_death(s, mono_ms());
    if (s->down) return FF_ERR_SESSION_DOWN;
    if (find_sub(s, corr_id) >= 0) return FF_ERR_DUPLICATE_ID;

    long idx = find_inst(s, ticker, field);
    if (idx < 0)
        return enqueue(s, FF_EVT_SESSION_STATUS, FF_ERR_UNKNOWN_SECURITY, corr_id, NAN, "SubscriptionFailure");
    if (isnan(s->insts[idx].value))
        return enqueue(s, FF_EVT_SESSION_STATUS, FF_ERR_NOT_NUMERIC, corr_id, NAN, "SubscriptionFailure");

    if (s->n_subs == s->cap_subs) {
        size_t ncap = s->cap_subs ? s->cap_subs * 2 : 8;
        subscription *ns = realloc(s->subs, ncap * sizeof *ns);
        if (!ns) return FF_ERR_NO_MEMORY;
        s->subs = ns; s->cap_subs = ncap;
    }
    subscription *sub = &s->subs[s->n_subs++];
    sub->corr_id = corr_id;
    sub->inst = (size_t)idx;
    sub->value = s->insts[idx].value;
    sub->next_due = mono_ms();   /* first tick (the initial value) right away */
    sub->ticked = 0;
    return enqueue(s, FF_EVT_SESSION_STATUS, FF_OK, corr_id, NAN, "SubscriptionStarted");
}

int ff_unsubscribe(ff_session *s, uint64_t corr_id) {
    if (!s || corr_id == 0) return FF_ERR_INVALID_ARG;
    check_death(s, mono_ms());
    if (s->down) return FF_ERR_SESSION_DOWN;
    long i = find_sub(s, corr_id);
    if (i < 0) return FF_ERR_NOT_FOUND;
    s->subs[i] = s->subs[--s->n_subs];   /* order does not matter */
    return FF_OK;
}

int ff_request(ff_session *s, uint64_t corr_id, const char *ticker, const char *field) {
    if (!s || !ticker || !field || corr_id == 0) return FF_ERR_INVALID_ARG;
    check_death(s, mono_ms());
    if (s->down) return FF_ERR_SESSION_DOWN;

    if (s->quota == 0)
        return enqueue(s, FF_EVT_RESPONSE, FF_ERR_QUOTA_EXCEEDED, corr_id, NAN, NULL);
    if (s->quota > 0) s->quota--;

    long idx = find_inst(s, ticker, field);
    if (idx < 0)
        return enqueue(s, FF_EVT_RESPONSE, FF_ERR_UNKNOWN_SECURITY, corr_id, NAN, NULL);
    return enqueue(s, FF_EVT_RESPONSE, FF_OK, corr_id, s->insts[idx].value, s->insts[idx].text);
}

int ff_next_event(ff_session *s, uint32_t timeout_ms, ff_event **out) {
    if (!s || !out) return FF_ERR_INVALID_ARG;
    *out = NULL;
    int64_t deadline = mono_ms() + timeout_ms;

    for (;;) {
        int64_t now = mono_ms();
        check_death(s, now);

        if (s->down) {
            if (!s->down_reported) {
                s->down_reported = 1;
                return make_event(FF_EVT_SESSION_STATUS, FF_ERR_SESSION_DOWN, 0, NAN,
                                  "SessionTerminated", out);
            }
            return FF_ERR_SESSION_DOWN;
        }

        if (s->q_len) return dequeue(s, out);

        int stalled = s->stall_at_ms && now >= s->stall_at_ms;
        int64_t wake = deadline;
        if (s->die_at_ms && s->die_at_ms < wake) wake = s->die_at_ms;

        if (!stalled) {
            /* Earliest due subscription. */
            long due = -1;
            for (size_t i = 0; i < s->n_subs; i++)
                if (due < 0 || s->subs[i].next_due < s->subs[due].next_due) due = (long)i;
            if (due >= 0 && s->subs[due].next_due <= now) {
                subscription *sub = &s->subs[due];
                if (sub->ticked) {
                    /* random walk: up to +/-0.5% of the reference level, 3 dp */
                    double step = (rng_unit(s) - 0.5) * 0.01 * fabs(s->insts[sub->inst].value);
                    sub->value = round((sub->value + step) * 1000.0) / 1000.0;
                }
                sub->ticked = 1;  /* first event carries the reference value */
                sub->next_due = now + next_interval(s);
                return make_event(FF_EVT_SUBSCRIPTION_DATA, FF_OK, sub->corr_id, sub->value, NULL, out);
            }
            if (due >= 0 && s->subs[due].next_due < wake) wake = s->subs[due].next_due;
            if (s->stall_at_ms && s->stall_at_ms < wake) wake = s->stall_at_ms;
        }

        if (now >= deadline)
            return make_event(FF_EVT_TIMEOUT, FF_OK, 0, NAN, NULL, out);
        sleep_ms(wake - now);
    }
}

void ff_free_event(ff_event *ev) {
    if (!ev) return;
    free(ev->text);
    free(ev);
}

void ff_terminate(ff_session *s) {
    if (!s) return;
    for (size_t i = 0; i < s->n_insts; i++) {
        free(s->insts[i].ticker);
        free(s->insts[i].field);
        free(s->insts[i].text);
    }
    free(s->insts);
    free(s->subs);
    for (size_t i = 0; i < s->q_len; i++) free(s->queue[(s->q_head + i) % s->q_cap].ev.text);
    free(s->queue);
    free(s);
}
