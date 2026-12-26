//! Error types for fallible constructors and validation (`#![no_std]`-compatible).

use core::fmt;

/// Error returned by fallible `xform` constructors when configuration invariants are violated.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum XformError {
    /// `BatchDriver` was constructed with `batch_size == 0`.
    InvalidBatchSize,
    /// `Chunk` was constructed with `size == 0`.
    InvalidChunkSize,
    /// `Window` was constructed with `size == 0`.
    InvalidWindowSize,
    /// `Parallel` (with `ParallelPolicy::RequireN`) required more successes than children.
    InvalidThreshold {
        /// Number of succeeding children required by the policy.
        required: usize,
        /// Total number of children supplied.
        total: usize,
    },
    /// A composite node was constructed with zero children where at least one is required.
    EmptyComposite,
}

impl fmt::Display for XformError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            XformError::InvalidBatchSize => f.write_str("batch_size must be greater than 0"),
            XformError::InvalidChunkSize => f.write_str("chunk size must be greater than 0"),
            XformError::InvalidWindowSize => f.write_str("window size must be greater than 0"),
            XformError::InvalidThreshold { required, total } => write!(
                f,
                "invalid parallel threshold: required {required} successes, but only {total} children exist"
            ),
            XformError::EmptyComposite => f.write_str("composite node requires at least one child"),
        }
    }
}

impl core::error::Error for XformError {}
