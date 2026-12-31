//! Iterative three-color DFS cycle detection over `BtSpec::definitions`.

use alloc::collections::BTreeMap;
use alloc::string::{String, ToString as _};
use alloc::vec;
use alloc::vec::Vec;

use super::super::ast::{BtNodeKind, BtNodeSpec};
use super::super::error::DslError;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Color {
    White,
    Gray,
    Black,
}

/// Collects direct local `definitions` targets referenced anywhere inside `root` (iteratively).
fn collect_local_sub_edges<'a>(
    root: &'a BtNodeSpec,
    definitions: &'a BTreeMap<String, BtNodeSpec>,
) -> Vec<&'a str> {
    let mut edges = Vec::new();
    let mut stack = vec![root];
    while let Some(node) = stack.pop() {
        match &node.kind {
            BtNodeKind::Sub(name) => {
                if definitions.contains_key(name) {
                    edges.push(name.as_str());
                }
            }
            BtNodeKind::Condition(_)
            | BtNodeKind::Action(_)
            | BtNodeKind::TryAction(_)
            | BtNodeKind::ActionAsync(_)
            | BtNodeKind::TryActionAsync(_) => {}
            BtNodeKind::Sequence(ch)
            | BtNodeKind::SequenceMem(ch)
            | BtNodeKind::Fallback(ch)
            | BtNodeKind::FallbackMem(ch)
            | BtNodeKind::ParallelRace(ch) => {
                for c in ch.iter().rev() {
                    stack.push(c);
                }
            }
            BtNodeKind::SequenceThreshold(s) => {
                for c in s.children.iter().rev() {
                    stack.push(c);
                }
            }
            BtNodeKind::RandomFallback(s) => {
                for c in s.children.iter().rev() {
                    stack.push(c);
                }
            }
            BtNodeKind::Decision(s) => {
                stack.push(&s.otherwise);
                stack.push(&s.then);
            }
            BtNodeKind::Guard(s) => stack.push(&s.child),
            BtNodeKind::Switch(s) => {
                stack.push(&s.default);
                for c in s.cases.values().rev() {
                    stack.push(c);
                }
            }
            BtNodeKind::Invert(c)
            | BtNodeKind::ForceSuccess(c)
            | BtNodeKind::ForceFailure(c)
            | BtNodeKind::RunOnce(c)
            | BtNodeKind::RetryUntilSuccess(c)
            | BtNodeKind::RetryUntilFailure(c) => stack.push(c),
            BtNodeKind::Cooldown(s) | BtNodeKind::DelayAsync(s) | BtNodeKind::Timeout(s) => {
                stack.push(&s.child);
            }
            BtNodeKind::Retry(s) | BtNodeKind::RetryTicks(s) | BtNodeKind::RepeatN(s) => {
                stack.push(&s.child);
            }
            BtNodeKind::RepeatWhile(s) | BtNodeKind::DoWhile(s) => stack.push(&s.child),
            BtNodeKind::RepeatUntil(s) => stack.push(&s.child),
            BtNodeKind::ParallelJoin(s) => {
                stack.push(&s.right);
                stack.push(&s.left);
            }
        }
    }
    edges
}

/// Iterative three-color DFS over `definitions` rejecting any direct or indirect cycle.
pub(super) fn check_definition_cycles(
    definitions: &BTreeMap<String, BtNodeSpec>,
) -> Result<(), DslError> {
    let mut colors: BTreeMap<&str, Color> = definitions
        .keys()
        .map(|k| (k.as_str(), Color::White))
        .collect();
    let adj: BTreeMap<&str, Vec<&str>> = definitions
        .iter()
        .map(|(k, node)| (k.as_str(), collect_local_sub_edges(node, definitions)))
        .collect();

    let mut path_stack: Vec<&str> = Vec::new();
    let mut dfs_stack: Vec<(&str, usize)> = Vec::new();

    for start in definitions.keys().map(String::as_str) {
        if colors[start] != Color::White {
            continue;
        }
        colors.insert(start, Color::Gray);
        path_stack.push(start);
        dfs_stack.push((start, 0));

        while let Some((curr, next_idx)) = dfs_stack.last_mut() {
            let curr = *curr;
            let edges = &adj[curr];
            if *next_idx < edges.len() {
                let target = edges[*next_idx];
                *next_idx += 1;
                match colors[target] {
                    Color::Gray => {
                        let pos = path_stack
                            .iter()
                            .position(|&name| name == target)
                            .expect("gray node must be on path stack");
                        let mut cycle: Vec<String> = path_stack[pos..]
                            .iter()
                            .map(|&name| name.to_string())
                            .collect();
                        cycle.push(target.to_string());
                        return Err(DslError::CyclicDefinition { cycle });
                    }
                    Color::White => {
                        colors.insert(target, Color::Gray);
                        path_stack.push(target);
                        dfs_stack.push((target, 0));
                    }
                    Color::Black => {}
                }
            } else {
                dfs_stack.pop();
                path_stack.pop();
                colors.insert(curr, Color::Black);
            }
        }
    }

    Ok(())
}
