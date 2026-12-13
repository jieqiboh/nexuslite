//! Safe wrapper over the `fakefeed` C library.
//!
//! All `unsafe` in the project lives in this crate. The rules it keeps:
//! - Every string passed to C is a `CString` that outlives the call; C copies
//!   anything it keeps (see `ff_init`).
//! - Every `ff_event*` returned by C is copied into owned Rust values and freed
//!   exactly once, by a drop guard, even if copying panics.
//! - The session pointer is freed exactly once, in `Drop`.
//! - The C session is not thread-safe. Every method takes `&mut self`, so the
//!   borrow checker guarantees one caller at a time. `Session` is `Send` (the C
//!   side has no thread affinity) so it can be moved onto a dedicated market
//!   thread, but it is not `Sync`.

mod data;
mod error;
pub mod ffi;

pub use data::{load_instruments, parse_instruments, Instrument};
pub use error::FeedError;

use std::ffi::{CStr, CString};
use std::ptr::{self, NonNull};
use std::time::Duration;

use error::{check, status};

/// Correlation id: chosen by the caller, echoed back on every event for that
/// subscription or request. 0 is reserved for session-wide events.
pub type CorrId = u64;

/// One streamed value for one subscription.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct Tick {
    pub corr_id: CorrId,
    pub value: f64,
    /// Source timestamp (stamped by the feed), Unix epoch milliseconds.
    pub ts: i64,
}

/// Result of a one-shot reference lookup.
#[derive(Debug, Clone, PartialEq)]
pub struct Lookup {
    /// `None` for non-numeric fields such as a maturity date.
    pub value: Option<f64>,
    pub text: String,
    pub ts: i64,
}

#[derive(Debug, Clone, PartialEq)]
pub enum Event {
    Data(Tick),
    Response {
        corr_id: CorrId,
        result: Result<Lookup, FeedError>,
    },
    /// Session or subscription status. `corr_id` is `None` for session-wide
    /// events such as `SessionStarted` / `SessionTerminated`.
    Status {
        corr_id: Option<CorrId>,
        result: Result<(), FeedError>,
        text: String,
        ts: i64,
    },
    Timeout,
}

/// Session settings, including the failure switches.
#[derive(Debug, Clone)]
pub struct Options {
    pub instruments: Vec<Instrument>,
    pub tick_min: Duration,
    pub tick_max: Duration,
    /// Session terminates after this long.
    pub die_after: Option<Duration>,
    /// Ticks stop after this long; the session stays up.
    pub stall_after: Option<Duration>,
    /// Max number of lookups; `None` is unlimited.
    pub lookup_quota: Option<u32>,
    pub seed: u64,
}

impl Default for Options {
    fn default() -> Self {
        Self {
            instruments: Vec::new(),
            tick_min: Duration::from_secs(1),
            tick_max: Duration::from_secs(3),
            die_after: None,
            stall_after: None,
            lookup_quota: None,
            seed: 0,
        }
    }
}

fn ms_u32(d: Duration) -> u32 {
    u32::try_from(d.as_millis()).unwrap_or(u32::MAX)
}

fn cstring(s: &str) -> Result<CString, FeedError> {
    CString::new(s).map_err(|_| FeedError::InvalidArg) // interior NUL
}

/// An open fakefeed session. Dropping it terminates the session.
pub struct Session {
    raw: NonNull<ffi::ff_session>,
}

// SAFETY: the C session has no thread affinity (no thread-locals, no
// callbacks on other threads); it only requires that calls are not
// concurrent. Moving it to another thread is fine. We do not implement Sync,
// and every method takes &mut self, so concurrent calls are impossible.
unsafe impl Send for Session {}

impl Session {
    pub fn new(opts: &Options) -> Result<Self, FeedError> {
        // Owned C strings live until the end of this function, which is
        // after ff_init returns. ff_init copies what it keeps.
        let owned = opts
            .instruments
            .iter()
            .map(|i| Ok((cstring(&i.ticker)?, cstring(&i.field)?, cstring(&i.value)?)))
            .collect::<Result<Vec<_>, FeedError>>()?;
        let c_insts: Vec<ffi::ff_instrument> = owned
            .iter()
            .map(|(t, f, v)| ffi::ff_instrument { ticker: t.as_ptr(), field: f.as_ptr(), value: v.as_ptr() })
            .collect();

        let c_opts = ffi::ff_options {
            instruments: if c_insts.is_empty() { ptr::null() } else { c_insts.as_ptr() },
            n_instruments: c_insts.len(),
            tick_min_ms: ms_u32(opts.tick_min).max(1),
            tick_max_ms: ms_u32(opts.tick_max).max(1),
            die_after_ms: opts.die_after.map_or(0, |d| ms_u32(d).max(1)),
            stall_after_ms: opts.stall_after.map_or(0, |d| ms_u32(d).max(1)),
            lookup_quota: opts.lookup_quota.map_or(-1, |q| i32::try_from(q).unwrap_or(i32::MAX)),
            seed: opts.seed,
        };

        let mut out: *mut ffi::ff_session = ptr::null_mut();
        // SAFETY: c_opts and every pointer inside it are valid for the call;
        // out is a valid place to write the handle.
        check(unsafe { ffi::ff_init(&c_opts, &mut out) })?;
        let raw = NonNull::new(out).ok_or(FeedError::NoMemory)?;
        Ok(Self { raw })
    }

    pub fn subscribe(&mut self, corr_id: CorrId, ticker: &str, field: &str) -> Result<(), FeedError> {
        let (t, f) = (cstring(ticker)?, cstring(field)?);
        // SAFETY: valid session; t and f outlive the call.
        check(unsafe { ffi::ff_subscribe(self.raw.as_ptr(), corr_id, t.as_ptr(), f.as_ptr()) })
    }

    pub fn unsubscribe(&mut self, corr_id: CorrId) -> Result<(), FeedError> {
        // SAFETY: valid session.
        check(unsafe { ffi::ff_unsubscribe(self.raw.as_ptr(), corr_id) })
    }

    pub fn request(&mut self, corr_id: CorrId, ticker: &str, field: &str) -> Result<(), FeedError> {
        let (t, f) = (cstring(ticker)?, cstring(field)?);
        // SAFETY: valid session; t and f outlive the call.
        check(unsafe { ffi::ff_request(self.raw.as_ptr(), corr_id, t.as_ptr(), f.as_ptr()) })
    }

    /// Block up to `timeout` for the next event. Returns `Event::Timeout` if
    /// nothing arrived. After the session dies, the first call returns a
    /// `SessionTerminated` status event and later calls return `Err(SessionDown)`.
    pub fn next_event(&mut self, timeout: Duration) -> Result<Event, FeedError> {
        let mut ev: *mut ffi::ff_event = ptr::null_mut();
        // SAFETY: valid session; ev is a valid out-pointer.
        check(unsafe { ffi::ff_next_event(self.raw.as_ptr(), ms_u32(timeout), &mut ev) })?;
        let ev = NonNull::new(ev).ok_or(FeedError::NoMemory)?;
        let _guard = EventGuard(ev);
        // SAFETY: on FF_OK the library hands us a valid, initialised event that
        // we own until ff_free_event (run by _guard at end of scope).
        Ok(unsafe { convert(ev.as_ref()) })
    }
}

impl Drop for Session {
    fn drop(&mut self) {
        // SAFETY: raw came from ff_init and is freed only here.
        unsafe { ffi::ff_terminate(self.raw.as_ptr()) }
    }
}

/// Frees an event when it goes out of scope, so a panic while copying
/// cannot leak it.
struct EventGuard(NonNull<ffi::ff_event>);

impl Drop for EventGuard {
    fn drop(&mut self) {
        // SAFETY: the pointer came from ff_next_event and is freed only here.
        unsafe { ffi::ff_free_event(self.0.as_ptr()) }
    }
}

/// Copy a C event into owned Rust values.
///
/// SAFETY: `e.text` must be NULL or a valid NUL-terminated string.
unsafe fn convert(e: &ffi::ff_event) -> Event {
    let text = if e.text.is_null() {
        String::new()
    } else {
        CStr::from_ptr(e.text).to_string_lossy().into_owned()
    };
    let num = (!e.value.is_nan()).then_some(e.value);
    match e.type_ {
        ffi::FF_EVT_SUBSCRIPTION_DATA => Event::Data(Tick { corr_id: e.corr_id, value: e.value, ts: e.ts_ms }),
        ffi::FF_EVT_RESPONSE => Event::Response {
            corr_id: e.corr_id,
            result: status(e.status).map(|()| Lookup { value: num, text, ts: e.ts_ms }),
        },
        ffi::FF_EVT_SESSION_STATUS => Event::Status {
            corr_id: (e.corr_id != 0).then_some(e.corr_id),
            result: status(e.status),
            text,
            ts: e.ts_ms,
        },
        _ => Event::Timeout,
    }
}
