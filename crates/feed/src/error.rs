use std::ffi::CStr;
use std::fmt;
use std::os::raw::c_int;

use crate::ffi;

/// A fakefeed return code, as a Rust value. Codes we don't know are kept
/// in `Other` rather than being squashed into a string.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum FeedError {
    InvalidArg,
    NoMemory,
    SessionDown,
    UnknownSecurity,
    QuotaExceeded,
    DuplicateId,
    NotFound,
    NotNumeric,
    Other(i32),
}

impl FeedError {
    pub(crate) fn from_code(code: c_int) -> Self {
        match code {
            ffi::FF_ERR_INVALID_ARG => Self::InvalidArg,
            ffi::FF_ERR_NO_MEMORY => Self::NoMemory,
            ffi::FF_ERR_SESSION_DOWN => Self::SessionDown,
            ffi::FF_ERR_UNKNOWN_SECURITY => Self::UnknownSecurity,
            ffi::FF_ERR_QUOTA_EXCEEDED => Self::QuotaExceeded,
            ffi::FF_ERR_DUPLICATE_ID => Self::DuplicateId,
            ffi::FF_ERR_NOT_FOUND => Self::NotFound,
            ffi::FF_ERR_NOT_NUMERIC => Self::NotNumeric,
            other => Self::Other(other),
        }
    }

    pub fn code(self) -> i32 {
        match self {
            Self::InvalidArg => ffi::FF_ERR_INVALID_ARG,
            Self::NoMemory => ffi::FF_ERR_NO_MEMORY,
            Self::SessionDown => ffi::FF_ERR_SESSION_DOWN,
            Self::UnknownSecurity => ffi::FF_ERR_UNKNOWN_SECURITY,
            Self::QuotaExceeded => ffi::FF_ERR_QUOTA_EXCEEDED,
            Self::DuplicateId => ffi::FF_ERR_DUPLICATE_ID,
            Self::NotFound => ffi::FF_ERR_NOT_FOUND,
            Self::NotNumeric => ffi::FF_ERR_NOT_NUMERIC,
            Self::Other(c) => c,
        }
    }

    /// The library's own static text for this code.
    pub fn message(self) -> &'static str {
        // SAFETY: ff_error_text returns a pointer to a static, NUL-terminated
        // string literal for every input, so 'static is accurate.
        unsafe { CStr::from_ptr(ffi::ff_error_text(self.code())) }
            .to_str()
            .unwrap_or("non-utf8 error text")
    }

    /// Whether the session is unusable after this error.
    pub fn is_fatal(self) -> bool {
        matches!(self, Self::SessionDown | Self::NoMemory)
    }
}

impl fmt::Display for FeedError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{} (code {})", self.message(), self.code())
    }
}

impl std::error::Error for FeedError {}

/// Turn a C return code into a Result.
pub(crate) fn check(code: c_int) -> Result<(), FeedError> {
    if code == ffi::FF_OK {
        Ok(())
    } else {
        Err(FeedError::from_code(code))
    }
}

/// Turn an event's `status` field into a Result.
pub(crate) fn status(code: i32) -> Result<(), FeedError> {
    check(code)
}
