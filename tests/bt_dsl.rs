//! External Behavior Tree DSL (`xform::bt::dsl`) integration tests:
//! `ParamValue` typed deserialization, JSON/YAML AST parity, `DslDuration`, DAG cycle detection,
//! `CompileLimits` validation, `BtRegistry`, flat sync bytecode VM, and `bt!` parity oracle.

#![cfg(feature = "bt-dsl")]

extern crate alloc;

#[path = "bt_dsl/ast_validate.rs"]
mod ast_validate;
#[path = "bt_dsl/limits_cycles.rs"]
mod limits_cycles;
#[path = "bt_dsl/oracle.rs"]
mod oracle;
#[path = "bt_dsl/param.rs"]
mod param;
#[path = "bt_dsl/sync_vm.rs"]
mod sync_vm;
