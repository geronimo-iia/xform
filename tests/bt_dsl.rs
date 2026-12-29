//! External Behavior Tree DSL (`xform::bt::dsl`) integration tests:
//! `ParamValue` typed deserialization, JSON/YAML AST parity, `DslDuration`, DAG cycle detection,
//! and `CompileLimits` validation.

#![cfg(feature = "bt-dsl")]

extern crate alloc;

#[path = "bt_dsl/ast_validate.rs"]
mod ast_validate;
#[path = "bt_dsl/limits_cycles.rs"]
mod limits_cycles;
#[path = "bt_dsl/param.rs"]
mod param;
