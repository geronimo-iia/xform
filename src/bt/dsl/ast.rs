//! Serde AST types for the external Behavior Tree DSL (`BtSpec`, `BtNodeSpec`, `BtNodeKind`,
//! `DslDuration`, `DslKey`).

mod scalars;
mod serde_impl;

use alloc::boxed::Box;
use alloc::collections::BTreeMap;
use alloc::string::String;
#[cfg(any(feature = "bt-dsl-json", feature = "bt-dsl-yaml"))]
use alloc::string::ToString as _;
use alloc::vec::Vec;

use serde::{Deserialize, Serialize};

pub use scalars::{DslDuration, DslKey};

#[cfg(any(feature = "bt-dsl-json", feature = "bt-dsl-yaml"))]
use super::error::DslError;
use super::param::ParamValue;

/// Top-level external Behavior Tree document deserialized from JSON, YAML, or any `serde` format.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct BtSpec {
    /// Schema version string (currently `"0.3"`).
    pub version: String,
    /// Optional pipeline name surfaced in `PipelineDescriptor::name`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub name: Option<String>,
    /// Named reusable subtrees referenced by `sub` nodes; must form an acyclic DAG.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub definitions: BTreeMap<String, BtNodeSpec>,
    /// Entry behavior tree node ticked for each input blackboard.
    pub root: BtNodeSpec,
}

impl BtSpec {
    /// Parses a [`BtSpec`] from a JSON string.
    ///
    /// # Errors
    ///
    /// Returns [`DslError::Parse`] if the JSON syntax or schema is invalid.
    #[cfg(feature = "bt-dsl-json")]
    pub fn from_json_str(src: &str) -> Result<Self, DslError> {
        serde_json::from_str(src).map_err(|err| DslError::Parse {
            format: "json",
            message: err.to_string(),
        })
    }

    /// Parses a [`BtSpec`] from a UTF-8 JSON byte slice.
    ///
    /// # Errors
    ///
    /// Returns [`DslError::Parse`] if the JSON syntax or schema is invalid.
    #[cfg(feature = "bt-dsl-json")]
    pub fn from_json_slice(src: &[u8]) -> Result<Self, DslError> {
        serde_json::from_slice(src).map_err(|err| DslError::Parse {
            format: "json",
            message: err.to_string(),
        })
    }

    /// Parses a [`BtSpec`] from a YAML string.
    ///
    /// # Errors
    ///
    /// Returns [`DslError::Parse`] if the YAML syntax or schema is invalid.
    #[cfg(feature = "bt-dsl-yaml")]
    pub fn from_yaml_str(src: &str) -> Result<Self, DslError> {
        serde_saphyr::from_str(src).map_err(|err| DslError::Parse {
            format: "yaml",
            message: err.to_string(),
        })
    }
}

/// Single Behavior Tree node combining optional `label` / `with` metadata with one operator.
#[derive(Debug, Clone, PartialEq)]
pub struct BtNodeSpec {
    /// Optional human-readable label for `Describe` and `tracing`.
    pub label: Option<String>,
    /// Optional typed configuration payload passed to the host factory at compile time.
    pub with: Option<ParamValue>,
    /// The operator payload for this node.
    pub kind: BtNodeKind,
}

impl BtNodeSpec {
    /// Constructs a [`BtNodeSpec`] without label or `with` parameters.
    #[must_use]
    pub const fn new(kind: BtNodeKind) -> Self {
        Self {
            label: None,
            with: None,
            kind,
        }
    }
}

/// Payload for `sequence_threshold`.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SequenceThresholdSpec {
    /// Minimum number of succeeding children required (`1 <= k <= children.len()`).
    pub k: usize,
    /// Ordered child nodes.
    pub children: Vec<BtNodeSpec>,
}

/// Payload for `random_fallback`.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RandomFallbackSpec {
    /// Name of the registered RNG factory.
    pub rng: String,
    /// Optional typed configuration payload passed to the RNG factory.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub with: Option<ParamValue>,
    /// Candidate child nodes shuffled per tick.
    pub children: Vec<BtNodeSpec>,
}

/// Payload for `decision`.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct DecisionSpec {
    /// Name of the registered condition factory.
    #[serde(rename = "if")]
    pub cond: String,
    /// Optional typed configuration payload passed to the condition factory.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub with: Option<ParamValue>,
    /// Branch ticked when the condition returns `true`.
    pub then: Box<BtNodeSpec>,
    /// Branch ticked when the condition returns `false`.
    #[serde(rename = "else")]
    pub otherwise: Box<BtNodeSpec>,
}

/// Payload for `guard`.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct GuardSpec {
    /// Name of the registered condition factory.
    #[serde(rename = "if")]
    pub cond: String,
    /// Optional typed configuration payload passed to the condition factory.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub with: Option<ParamValue>,
    /// Child ticked when the condition returns `true`.
    pub child: Box<BtNodeSpec>,
}

/// Payload for `switch`.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SwitchSpec {
    /// Name of the registered key projector.
    pub key: String,
    /// Exact discrete key branches.
    #[serde(default)]
    pub cases: BTreeMap<DslKey, BtNodeSpec>,
    /// Fallback branch when no case key matches.
    pub default: Box<BtNodeSpec>,
}

/// Payload for duration-parameterized single-child nodes (`cooldown`, `delay_async`, `timeout`).
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct DurationChildSpec {
    /// Duration threshold or delay.
    pub duration: DslDuration,
    /// Wrapped child node.
    pub child: Box<BtNodeSpec>,
}

/// Payload for count-parameterized single-child nodes (`retry`, `retry_ticks`, `repeat_n`).
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CountChildSpec {
    /// Bounded iteration or attempt count.
    pub n: usize,
    /// Wrapped child node.
    pub child: Box<BtNodeSpec>,
}

/// Payload for `repeat_while` and `do_while`.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RepeatWhileSpec {
    /// Name of the registered condition factory.
    #[serde(rename = "while")]
    pub cond: String,
    /// Optional typed configuration payload passed to the condition factory.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub with: Option<ParamValue>,
    /// Body child node.
    pub child: Box<BtNodeSpec>,
}

/// Payload for `repeat_until`.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RepeatUntilSpec {
    /// Name of the registered stop condition factory.
    #[serde(rename = "until")]
    pub cond: String,
    /// Optional typed configuration payload passed to the condition factory.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub with: Option<ParamValue>,
    /// Body child node.
    pub child: Box<BtNodeSpec>,
}

/// Payload for `parallel_join`.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ParallelJoinSpec {
    /// Name of the registered split/merge join codec.
    pub join: String,
    /// Success threshold (`1` or `2`).
    pub k: usize,
    /// Left branch operating on `B1`.
    pub left: Box<BtNodeSpec>,
    /// Right branch operating on `B2`.
    pub right: Box<BtNodeSpec>,
}

/// Complete set of Behavior Tree DSL operators.
#[derive(Debug, Clone, PartialEq)]
pub enum BtNodeKind {
    /// Synchronous predicate leaf (`condition`).
    Condition(String),
    /// Synchronous infallible action leaf (`action`).
    Action(String),
    /// Synchronous fallible action leaf (`try_action`).
    TryAction(String),
    /// Asynchronous infallible action leaf (`action_async`).
    ActionAsync(String),
    /// Asynchronous fallible action leaf (`try_action_async`).
    TryActionAsync(String),
    /// Subtree reference resolved against local `definitions` first, else host registry (`sub`).
    Sub(String),
    /// Reactive AND composite (`sequence`).
    Sequence(Vec<BtNodeSpec>),
    /// Memory AND composite (`sequence_mem`).
    SequenceMem(Vec<BtNodeSpec>),
    /// Threshold AND composite (`sequence_threshold`).
    SequenceThreshold(SequenceThresholdSpec),
    /// Reactive OR composite (`fallback` / `selector`).
    Fallback(Vec<BtNodeSpec>),
    /// Memory OR composite (`fallback_mem`).
    FallbackMem(Vec<BtNodeSpec>),
    /// Shuffled OR composite (`random_fallback`).
    RandomFallback(RandomFallbackSpec),
    /// Binary conditional branch (`decision`).
    Decision(DecisionSpec),
    /// Conditional guard (`guard`).
    Guard(GuardSpec),
    /// Discrete multi-way key router (`switch`).
    Switch(SwitchSpec),
    /// Status-inverting decorator (`invert`).
    Invert(Box<BtNodeSpec>),
    /// Maps `Failure` to `Success` (`force_success`).
    ForceSuccess(Box<BtNodeSpec>),
    /// Maps `Success` to `Failure` (`force_failure`).
    ForceFailure(Box<BtNodeSpec>),
    /// Caches first non-`Running` status (`run_once`).
    RunOnce(Box<BtNodeSpec>),
    /// Cooldown timer decorator (`cooldown`).
    Cooldown(DurationChildSpec),
    /// Intra-tick retry decorator (`retry`).
    Retry(CountChildSpec),
    /// Cross-tick retry decorator (`retry_ticks`).
    RetryTicks(CountChildSpec),
    /// Unbounded retry-until-success loop (`retry_until_success`).
    RetryUntilSuccess(Box<BtNodeSpec>),
    /// Unbounded retry-until-failure loop (`retry_until_failure`).
    RetryUntilFailure(Box<BtNodeSpec>),
    /// Bounded repeat loop (`repeat_n`).
    RepeatN(CountChildSpec),
    /// Condition-guarded repeat-while loop (`repeat_while`).
    RepeatWhile(RepeatWhileSpec),
    /// Condition-guarded repeat-until loop (`repeat_until`).
    RepeatUntil(RepeatUntilSpec),
    /// Post-tested do-while loop (`do_while`).
    DoWhile(RepeatWhileSpec),
    /// Async Tokio sleep decorator (`delay_async`).
    DelayAsync(DurationChildSpec),
    /// Async Tokio deadline decorator with rollback (`timeout`).
    Timeout(DurationChildSpec),
    /// Async Tokio biased race composite (`parallel_race`).
    ParallelRace(Vec<BtNodeSpec>),
    /// Async Tokio disjoint split/join composite (`parallel_join`).
    ParallelJoin(ParallelJoinSpec),
}

impl BtNodeKind {
    /// Returns the canonical DSL operator keyword for this node kind.
    #[must_use]
    pub const fn operator_name(&self) -> &'static str {
        match self {
            Self::Condition(_) => "condition",
            Self::Action(_) => "action",
            Self::TryAction(_) => "try_action",
            Self::ActionAsync(_) => "action_async",
            Self::TryActionAsync(_) => "try_action_async",
            Self::Sub(_) => "sub",
            Self::Sequence(_) => "sequence",
            Self::SequenceMem(_) => "sequence_mem",
            Self::SequenceThreshold(_) => "sequence_threshold",
            Self::Fallback(_) => "fallback",
            Self::FallbackMem(_) => "fallback_mem",
            Self::RandomFallback(_) => "random_fallback",
            Self::Decision(_) => "decision",
            Self::Guard(_) => "guard",
            Self::Switch(_) => "switch",
            Self::Invert(_) => "invert",
            Self::ForceSuccess(_) => "force_success",
            Self::ForceFailure(_) => "force_failure",
            Self::RunOnce(_) => "run_once",
            Self::Cooldown(_) => "cooldown",
            Self::Retry(_) => "retry",
            Self::RetryTicks(_) => "retry_ticks",
            Self::RetryUntilSuccess(_) => "retry_until_success",
            Self::RetryUntilFailure(_) => "retry_until_failure",
            Self::RepeatN(_) => "repeat_n",
            Self::RepeatWhile(_) => "repeat_while",
            Self::RepeatUntil(_) => "repeat_until",
            Self::DoWhile(_) => "do_while",
            Self::DelayAsync(_) => "delay_async",
            Self::Timeout(_) => "timeout",
            Self::ParallelRace(_) => "parallel_race",
            Self::ParallelJoin(_) => "parallel_join",
        }
    }
}
