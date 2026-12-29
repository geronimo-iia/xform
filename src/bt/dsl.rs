//! External Behavior Tree DSL (`xform-bt`) AST, typed parameter deserializer, and static
//! validator.
//!
//! This module provides `#![no_std]` + `alloc` data structures for loading Behavior Tree
//! definitions from any `serde`-supported format (including JSON via `bt-dsl-json` and YAML via
//! `bt-dsl-yaml`), validating schema versions, DAG acyclicity, and [`CompileLimits`], and
//! deserializing node `with` payloads into strongly typed Rust configuration structs via
//! [`ParamValue`].

mod ast;
mod error;
mod param;
mod validate;

pub use ast::{
    BtNodeKind, BtNodeSpec, BtSpec, CountChildSpec, DecisionSpec, DslDuration, DslKey,
    DurationChildSpec, GuardSpec, ParallelJoinSpec, RandomFallbackSpec, RepeatUntilSpec,
    RepeatWhileSpec, SequenceThresholdSpec, SwitchSpec,
};
pub use error::{DslError, LimitKind};
pub use param::{ParamError, ParamValue};
pub use validate::{CompileLimits, SPEC_VERSION};
