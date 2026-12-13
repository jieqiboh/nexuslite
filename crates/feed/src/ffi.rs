//! Raw declarations for `fakefeed/fakefeed.h`. Nothing here is safe to call
//! directly; use [`crate::Session`].
#![allow(non_camel_case_types)]

use std::os::raw::{c_char, c_int};

pub const FF_OK: c_int = 0;
pub const FF_ERR_INVALID_ARG: c_int = -1;
pub const FF_ERR_NO_MEMORY: c_int = -2;
pub const FF_ERR_SESSION_DOWN: c_int = -3;
pub const FF_ERR_UNKNOWN_SECURITY: c_int = -4;
pub const FF_ERR_QUOTA_EXCEEDED: c_int = -5;
pub const FF_ERR_DUPLICATE_ID: c_int = -6;
pub const FF_ERR_NOT_FOUND: c_int = -7;
pub const FF_ERR_NOT_NUMERIC: c_int = -8;

pub const FF_EVT_SUBSCRIPTION_DATA: i32 = 1;
pub const FF_EVT_RESPONSE: i32 = 2;
pub const FF_EVT_SESSION_STATUS: i32 = 3;
pub const FF_EVT_TIMEOUT: i32 = 4;

/// Opaque session handle. Zero-sized and unconstructible from Rust.
#[repr(C)]
pub struct ff_session {
    _private: [u8; 0],
}

#[repr(C)]
pub struct ff_instrument {
    pub ticker: *const c_char,
    pub field: *const c_char,
    pub value: *const c_char,
}

#[repr(C)]
pub struct ff_options {
    pub instruments: *const ff_instrument,
    pub n_instruments: usize,
    pub tick_min_ms: u32,
    pub tick_max_ms: u32,
    pub die_after_ms: u32,
    pub stall_after_ms: u32,
    pub lookup_quota: i32,
    pub seed: u64,
}

#[repr(C)]
pub struct ff_event {
    pub type_: i32,
    pub status: i32,
    pub corr_id: u64,
    pub value: f64,
    pub ts_ms: i64,
    pub text: *mut c_char,
}

extern "C" {
    pub fn ff_init(opts: *const ff_options, out: *mut *mut ff_session) -> c_int;
    pub fn ff_subscribe(s: *mut ff_session, corr_id: u64, ticker: *const c_char, field: *const c_char) -> c_int;
    pub fn ff_unsubscribe(s: *mut ff_session, corr_id: u64) -> c_int;
    pub fn ff_request(s: *mut ff_session, corr_id: u64, ticker: *const c_char, field: *const c_char) -> c_int;
    pub fn ff_next_event(s: *mut ff_session, timeout_ms: u32, out: *mut *mut ff_event) -> c_int;
    pub fn ff_free_event(ev: *mut ff_event);
    pub fn ff_terminate(s: *mut ff_session);
    pub fn ff_error_text(code: c_int) -> *const c_char;
}
