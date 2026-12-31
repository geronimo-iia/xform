//! Static AST validation and [`CompileLimits`] enforcement.

mod cycles;

use alloc::collections::{BTreeMap, BTreeSet};
use alloc::format;
use alloc::string::{String, ToString as _};
use alloc::vec;
use core::time::Duration;

use super::ast::{BtNodeKind, BtNodeSpec, BtSpec, DslDuration};
use super::error::{DslError, LimitKind};

/// Supported `BtSpec::version` schema version.
pub const SPEC_VERSION: &str = "0.3";

/// Resource and safety bounds enforced by [`BtSpec::validate`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CompileLimits {
    /// Maximum total expanded node count, including inlined `definitions` calls (default: `1_024`).
    pub max_nodes: usize,
    /// Maximum tree nesting depth (default: `64`).
    pub max_depth: usize,
    /// Maximum children per composite node or `switch` case table (default: `64`).
    pub max_children_per_node: usize,
    /// Maximum bounded loop/retry iteration count (`retry`, `retry_ticks`, `repeat_n`; default: `10_000`).
    pub max_loop_count: usize,
    /// Maximum allowed timer/cooldown duration (default: 24 hours).
    pub max_duration: Duration,
    /// Whether unbounded loops (`retry_until_*`, `repeat_while`, `repeat_until`, `do_while`) are
    /// permitted (default: `true`).
    pub allow_unbounded_loops: bool,
}

impl Default for CompileLimits {
    fn default() -> Self {
        Self {
            max_nodes: 1_024,
            max_depth: 64,
            max_children_per_node: 64,
            max_loop_count: 10_000,
            max_duration: Duration::from_hours(24),
            allow_unbounded_loops: true,
        }
    }
}

impl BtSpec {
    /// Validates schema version, `definitions` DAG acyclicity, threshold bounds, and all
    /// [`CompileLimits`] guards across `root` (with expanded `definitions`) and any unreferenced
    /// definitions.
    ///
    /// # Errors
    ///
    /// Returns a path-annotated [`DslError`] on the first detected violation.
    pub fn validate(&self, limits: &CompileLimits) -> Result<(), DslError> {
        if self.version != SPEC_VERSION {
            return Err(DslError::UnsupportedVersion {
                found: self.version.clone(),
                expected: SPEC_VERSION,
            });
        }

        cycles::check_definition_cycles(&self.definitions)?;

        let mut visited_defs = BTreeSet::new();
        validate_subtree(
            &self.root,
            "root".to_string(),
            &self.definitions,
            limits,
            &mut visited_defs,
        )?;

        for (name, def_node) in &self.definitions {
            if !visited_defs.contains(name.as_str()) {
                validate_subtree(
                    def_node,
                    format!("definitions[{name}]"),
                    &self.definitions,
                    limits,
                    &mut visited_defs,
                )?;
            }
        }

        Ok(())
    }
}

struct WorkItem<'a> {
    node: &'a BtNodeSpec,
    path: String,
    depth: usize,
}

fn check_children_len(len: usize, path: &str, limits: &CompileLimits) -> Result<(), DslError> {
    if len > limits.max_children_per_node {
        return Err(DslError::LimitExceeded {
            path: path.to_string(),
            kind: LimitKind::MaxChildrenPerNode,
            detail: format!(
                "{} children exceeds max {}",
                len, limits.max_children_per_node
            ),
        });
    }
    Ok(())
}

fn check_loop_count(n: usize, path: &str, limits: &CompileLimits) -> Result<(), DslError> {
    if n > limits.max_loop_count {
        return Err(DslError::LimitExceeded {
            path: path.to_string(),
            kind: LimitKind::MaxLoopCount,
            detail: format!("count {n} exceeds max {}", limits.max_loop_count),
        });
    }
    Ok(())
}

fn check_duration(dur: DslDuration, path: &str, limits: &CompileLimits) -> Result<(), DslError> {
    if dur.as_duration() > limits.max_duration {
        return Err(DslError::LimitExceeded {
            path: path.to_string(),
            kind: LimitKind::MaxDuration,
            detail: format!(
                "duration {dur} exceeds max {}",
                DslDuration::from_duration(limits.max_duration)
            ),
        });
    }
    Ok(())
}

fn check_unbounded_loop(
    op: &'static str,
    path: &str,
    limits: &CompileLimits,
) -> Result<(), DslError> {
    if !limits.allow_unbounded_loops {
        return Err(DslError::LimitExceeded {
            path: path.to_string(),
            kind: LimitKind::UnboundedLoop,
            detail: format!("unbounded loop `{op}` is disallowed"),
        });
    }
    Ok(())
}

#[allow(clippy::too_many_lines)]
fn validate_subtree<'a>(
    root: &'a BtNodeSpec,
    root_path: String,
    definitions: &'a BTreeMap<String, BtNodeSpec>,
    limits: &CompileLimits,
    visited_defs: &mut BTreeSet<&'a str>,
) -> Result<(), DslError> {
    let mut expanded_nodes: usize = 0;
    let mut stack = vec![WorkItem {
        node: root,
        path: root_path,
        depth: 1,
    }];

    while let Some(WorkItem { node, path, depth }) = stack.pop() {
        if depth > limits.max_depth {
            return Err(DslError::LimitExceeded {
                path,
                kind: LimitKind::MaxDepth,
                detail: format!("depth {depth} exceeds max {}", limits.max_depth),
            });
        }

        // Local `sub` nodes inline their definition rather than emitting an extra VM node.
        if let BtNodeKind::Sub(name) = &node.kind
            && let Some(def) = definitions.get(name)
        {
            visited_defs.insert(name.as_str());
            stack.push(WorkItem {
                node: def,
                path: format!("{path}.sub[{name}]"),
                depth: depth + 1,
            });
            continue;
        }

        expanded_nodes = expanded_nodes.saturating_add(1);
        if expanded_nodes > limits.max_nodes {
            return Err(DslError::LimitExceeded {
                path,
                kind: LimitKind::MaxNodes,
                detail: format!(
                    "expanded node count {expanded_nodes} exceeds max {}",
                    limits.max_nodes
                ),
            });
        }

        let op = node.kind.operator_name();
        match &node.kind {
            BtNodeKind::Condition(_)
            | BtNodeKind::Action(_)
            | BtNodeKind::TryAction(_)
            | BtNodeKind::ActionAsync(_)
            | BtNodeKind::TryActionAsync(_)
            | BtNodeKind::Sub(_) => {}

            BtNodeKind::Sequence(ch)
            | BtNodeKind::SequenceMem(ch)
            | BtNodeKind::Fallback(ch)
            | BtNodeKind::FallbackMem(ch)
            | BtNodeKind::ParallelRace(ch) => {
                check_children_len(ch.len(), &path, limits)?;
                for (i, c) in ch.iter().enumerate().rev() {
                    stack.push(WorkItem {
                        node: c,
                        path: format!("{path}.{op}[{i}]"),
                        depth: depth + 1,
                    });
                }
            }

            BtNodeKind::SequenceThreshold(s) => {
                check_children_len(s.children.len(), &path, limits)?;
                if s.k == 0 || s.k > s.children.len() {
                    return Err(DslError::InvalidThreshold {
                        path,
                        operator: "sequence_threshold",
                        k: s.k,
                        max: s.children.len(),
                    });
                }
                for (i, c) in s.children.iter().enumerate().rev() {
                    stack.push(WorkItem {
                        node: c,
                        path: format!("{path}.{op}[{i}]"),
                        depth: depth + 1,
                    });
                }
            }

            BtNodeKind::RandomFallback(s) => {
                check_children_len(s.children.len(), &path, limits)?;
                for (i, c) in s.children.iter().enumerate().rev() {
                    stack.push(WorkItem {
                        node: c,
                        path: format!("{path}.{op}[{i}]"),
                        depth: depth + 1,
                    });
                }
            }

            BtNodeKind::Decision(s) => {
                stack.push(WorkItem {
                    node: &s.otherwise,
                    path: format!("{path}.decision.else"),
                    depth: depth + 1,
                });
                stack.push(WorkItem {
                    node: &s.then,
                    path: format!("{path}.decision.then"),
                    depth: depth + 1,
                });
            }

            BtNodeKind::Guard(s) => {
                stack.push(WorkItem {
                    node: &s.child,
                    path: format!("{path}.guard"),
                    depth: depth + 1,
                });
            }

            BtNodeKind::Switch(s) => {
                check_children_len(s.cases.len(), &path, limits)?;
                stack.push(WorkItem {
                    node: &s.default,
                    path: format!("{path}.switch.default"),
                    depth: depth + 1,
                });
                for (key, c) in s.cases.iter().rev() {
                    stack.push(WorkItem {
                        node: c,
                        path: format!("{path}.switch[{key}]"),
                        depth: depth + 1,
                    });
                }
            }

            BtNodeKind::Invert(c)
            | BtNodeKind::ForceSuccess(c)
            | BtNodeKind::ForceFailure(c)
            | BtNodeKind::RunOnce(c) => {
                stack.push(WorkItem {
                    node: c,
                    path: format!("{path}.{op}"),
                    depth: depth + 1,
                });
            }

            BtNodeKind::Cooldown(s) | BtNodeKind::DelayAsync(s) | BtNodeKind::Timeout(s) => {
                check_duration(s.duration, &path, limits)?;
                stack.push(WorkItem {
                    node: &s.child,
                    path: format!("{path}.{op}"),
                    depth: depth + 1,
                });
            }

            BtNodeKind::Retry(s) | BtNodeKind::RetryTicks(s) | BtNodeKind::RepeatN(s) => {
                check_loop_count(s.n, &path, limits)?;
                stack.push(WorkItem {
                    node: &s.child,
                    path: format!("{path}.{op}"),
                    depth: depth + 1,
                });
            }

            BtNodeKind::RetryUntilSuccess(c) | BtNodeKind::RetryUntilFailure(c) => {
                check_unbounded_loop(op, &path, limits)?;
                stack.push(WorkItem {
                    node: c,
                    path: format!("{path}.{op}"),
                    depth: depth + 1,
                });
            }

            BtNodeKind::RepeatWhile(s) | BtNodeKind::DoWhile(s) => {
                check_unbounded_loop(op, &path, limits)?;
                stack.push(WorkItem {
                    node: &s.child,
                    path: format!("{path}.{op}"),
                    depth: depth + 1,
                });
            }

            BtNodeKind::RepeatUntil(s) => {
                check_unbounded_loop(op, &path, limits)?;
                stack.push(WorkItem {
                    node: &s.child,
                    path: format!("{path}.{op}"),
                    depth: depth + 1,
                });
            }

            BtNodeKind::ParallelJoin(s) => {
                if s.k == 0 || s.k > 2 {
                    return Err(DslError::InvalidThreshold {
                        path,
                        operator: "parallel_join",
                        k: s.k,
                        max: 2,
                    });
                }
                stack.push(WorkItem {
                    node: &s.right,
                    path: format!("{path}.parallel_join.right"),
                    depth: depth + 1,
                });
                stack.push(WorkItem {
                    node: &s.left,
                    path: format!("{path}.parallel_join.left"),
                    depth: depth + 1,
                });
            }
        }
    }

    Ok(())
}
