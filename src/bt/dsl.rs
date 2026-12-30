//! External Behavior Tree DSL (`xform-bt`) AST, typed parameter deserializer, static
//! validator, host registry, and flat bytecode virtual machines.
//!
//! This module provides `#![no_std]` + `alloc` data structures for loading Behavior Tree
//! definitions from any `serde`-supported format (including JSON via `bt-dsl-json` and YAML via
//! `bt-dsl-yaml`), validating schema versions, DAG acyclicity, and [`CompileLimits`],
//! binding typed host leaves and subtrees via [`BtRegistry`], and compiling flat synchronous
//! ([`CompiledSyncBt`]) and asynchronous ([`CompiledAsyncBt`]) transducers.

mod ast;
mod async_vm;
mod codegen;
mod error;
mod param;
mod registry;
mod sync_vm;
mod validate;

pub use ast::{
    BtNodeKind, BtNodeSpec, BtSpec, CountChildSpec, DecisionSpec, DslDuration, DslKey,
    DurationChildSpec, GuardSpec, ParallelJoinSpec, RandomFallbackSpec, RepeatUntilSpec,
    RepeatWhileSpec, SequenceThresholdSpec, SwitchSpec,
};
pub use async_vm::CompiledAsyncBt;
pub use codegen::emit_bt_macro_source;
pub use error::{DslError, LimitKind};
pub use param::{ParamError, ParamValue};
pub use registry::BtRegistry;
pub use sync_vm::CompiledSyncBt;
pub use validate::{CompileLimits, SPEC_VERSION};
