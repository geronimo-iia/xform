//! Structured path-annotated error types for the external Behavior Tree DSL.

use alloc::string::String;
use alloc::vec::Vec;
use core::fmt;

use super::param::ParamError;

/// Specific [`CompileLimits`](crate::bt::dsl::CompileLimits) guard violated during validation.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum LimitKind {
    /// Total expanded node count (including inlined `definitions`) exceeded `max_nodes`.
    MaxNodes,
    /// Tree nesting depth exceeded `max_depth`.
    MaxDepth,
    /// Children count on a composite or `switch` exceeded `max_children_per_node`.
    MaxChildrenPerNode,
    /// Bounded loop/retry count exceeded `max_loop_count`.
    MaxLoopCount,
    /// Timer or cooldown duration exceeded `max_duration`.
    MaxDuration,
    /// Unbounded loop operator encountered while `allow_unbounded_loops` is `false`.
    UnboundedLoop,
}

impl fmt::Display for LimitKind {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let name = match self {
            Self::MaxNodes => "max_nodes",
            Self::MaxDepth => "max_depth",
            Self::MaxChildrenPerNode => "max_children_per_node",
            Self::MaxLoopCount => "max_loop_count",
            Self::MaxDuration => "max_duration",
            Self::UnboundedLoop => "allow_unbounded_loops",
        };
        f.write_str(name)
    }
}

/// Structured error returned while parsing, validating, or compiling a Behavior Tree DSL document.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum DslError {
    /// Document deserialization from JSON, YAML, or another format failed.
    Parse {
        /// Format identifier (e.g. `"json"`, `"yaml"`).
        format: &'static str,
        /// Underlying parser diagnostic.
        message: String,
    },
    /// Document `version` field is not supported.
    UnsupportedVersion {
        /// Version found in the document.
        found: String,
        /// Expected schema version (currently `"0.3"`).
        expected: &'static str,
    },
    /// Cyclic `sub` reference detected among `definitions`.
    CyclicDefinition {
        /// Ordered cycle chain of definition names (e.g. `["a", "b", "a"]`).
        cycle: Vec<String>,
    },
    /// A static [`CompileLimits`](crate::bt::dsl::CompileLimits) guard was violated.
    LimitExceeded {
        /// Dot/bracket tree path where the violation occurred (e.g. `root.sequence[1].switch[patrol]`).
        path: String,
        /// Guard that triggered the rejection.
        kind: LimitKind,
        /// Human-readable detail of observed vs. permitted limits.
        detail: String,
    },
    /// Referenced host factory or operator name was not registered.
    UnknownOperator {
        /// Tree path where the reference occurred.
        path: String,
        /// Operator category (e.g. `"condition"`, `"action"`, `"sub"`, `"key"`, `"rng"`, `"join"`).
        kind: &'static str,
        /// Missing registered name.
        name: String,
    },
    /// Node `with` payload failed typed deserialization into the host factory's config struct.
    InvalidParams {
        /// Tree path of the node whose parameters failed to deserialize.
        path: String,
        /// Operator name.
        operator: String,
        /// Parameter deserialization error including nested field path.
        error: ParamError,
    },
    /// An async-only operator was encountered during synchronous compilation.
    AsyncInSyncCompile {
        /// Tree path of the async operator.
        path: String,
        /// Operator keyword (e.g. `"action_async"`, `"timeout"`).
        operator: &'static str,
    },
    /// An operator requires a Cargo feature disabled in this build.
    FeatureRequired {
        /// Tree path of the operator.
        path: String,
        /// Operator keyword (e.g. `"cooldown"`, `"delay_async"`).
        operator: &'static str,
        /// Required Cargo feature name (e.g. `"std"`, `"tokio"`).
        feature: &'static str,
    },
    /// An operator requires blackboard cloning (`BtRegistry::new_clonable`).
    CloneRequired {
        /// Tree path of the operator.
        path: String,
        /// Operator keyword (e.g. `"timeout"`, `"parallel_race"`).
        operator: &'static str,
    },
    /// Threshold `k` on `sequence_threshold` or `parallel_join` is out of valid bounds.
    InvalidThreshold {
        /// Tree path of the node.
        path: String,
        /// Operator keyword (`"sequence_threshold"` or `"parallel_join"`).
        operator: &'static str,
        /// Observed threshold `k`.
        k: usize,
        /// Valid upper bound (`children.len()` or `2`).
        max: usize,
    },
}

impl DslError {
    /// Returns the tree path associated with this error, if applicable.
    #[must_use]
    pub fn path(&self) -> Option<&str> {
        match self {
            Self::LimitExceeded { path, .. }
            | Self::UnknownOperator { path, .. }
            | Self::InvalidParams { path, .. }
            | Self::AsyncInSyncCompile { path, .. }
            | Self::FeatureRequired { path, .. }
            | Self::CloneRequired { path, .. }
            | Self::InvalidThreshold { path, .. } => Some(path.as_str()),
            Self::Parse { .. }
            | Self::UnsupportedVersion { .. }
            | Self::CyclicDefinition { .. } => None,
        }
    }
}

impl fmt::Display for DslError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Parse { format, message } => {
                write!(f, "failed to parse {format} behavior tree spec: {message}")
            }
            Self::UnsupportedVersion { found, expected } => {
                write!(
                    f,
                    "unsupported behavior tree spec version `{found}` (expected `{expected}`)"
                )
            }
            Self::CyclicDefinition { cycle } => {
                write!(f, "cyclic definition reference: {}", cycle.join(" -> "))
            }
            Self::LimitExceeded { path, kind, detail } => {
                write!(f, "at `{path}`: limit `{kind}` exceeded ({detail})")
            }
            Self::UnknownOperator { path, kind, name } => {
                write!(f, "at `{path}`: unknown {kind} `{name}`")
            }
            Self::InvalidParams {
                path,
                operator,
                error,
            } => {
                write!(f, "at `{path}` ({operator}): invalid parameters: {error}")
            }
            Self::AsyncInSyncCompile { path, operator } => {
                write!(
                    f,
                    "at `{path}`: async operator `{operator}` cannot be compiled in sync mode"
                )
            }
            Self::FeatureRequired {
                path,
                operator,
                feature,
            } => {
                write!(
                    f,
                    "at `{path}`: operator `{operator}` requires Cargo feature `{feature}`"
                )
            }
            Self::CloneRequired { path, operator } => {
                write!(
                    f,
                    "at `{path}`: operator `{operator}` requires a clonable blackboard registry"
                )
            }
            Self::InvalidThreshold {
                path,
                operator,
                k,
                max,
            } => {
                write!(
                    f,
                    "at `{path}`: `{operator}` requires 1 <= k <= {max}, got k = {k}"
                )
            }
        }
    }
}

impl core::error::Error for DslError {}
