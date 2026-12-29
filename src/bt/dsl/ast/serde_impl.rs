//! Custom `serde::Serialize` and `serde::Deserialize` for [`BtNodeSpec`].

use alloc::format;
use alloc::string::String;
use core::fmt;

use serde::de::{self, MapAccess, Visitor};
use serde::ser::SerializeMap as _;
use serde::{Deserialize, Deserializer, Serialize, Serializer};

use super::{BtNodeKind, BtNodeSpec};

impl Serialize for BtNodeSpec {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        let len = 1 + usize::from(self.label.is_some()) + usize::from(self.with.is_some());
        let mut map = serializer.serialize_map(Some(len))?;
        if let Some(label) = &self.label {
            map.serialize_entry("label", label)?;
        }
        if let Some(with) = &self.with {
            map.serialize_entry("with", with)?;
        }
        let op = self.kind.operator_name();
        match &self.kind {
            BtNodeKind::Condition(v)
            | BtNodeKind::Action(v)
            | BtNodeKind::TryAction(v)
            | BtNodeKind::ActionAsync(v)
            | BtNodeKind::TryActionAsync(v)
            | BtNodeKind::Sub(v) => map.serialize_entry(op, v)?,
            BtNodeKind::Sequence(v)
            | BtNodeKind::SequenceMem(v)
            | BtNodeKind::Fallback(v)
            | BtNodeKind::FallbackMem(v)
            | BtNodeKind::ParallelRace(v) => map.serialize_entry(op, v)?,
            BtNodeKind::SequenceThreshold(v) => map.serialize_entry(op, v)?,
            BtNodeKind::RandomFallback(v) => map.serialize_entry(op, v)?,
            BtNodeKind::Decision(v) => map.serialize_entry(op, v)?,
            BtNodeKind::Guard(v) => map.serialize_entry(op, v)?,
            BtNodeKind::Switch(v) => map.serialize_entry(op, v)?,
            BtNodeKind::Invert(v)
            | BtNodeKind::ForceSuccess(v)
            | BtNodeKind::ForceFailure(v)
            | BtNodeKind::RunOnce(v)
            | BtNodeKind::RetryUntilSuccess(v)
            | BtNodeKind::RetryUntilFailure(v) => map.serialize_entry(op, v)?,
            BtNodeKind::Cooldown(v) | BtNodeKind::DelayAsync(v) | BtNodeKind::Timeout(v) => {
                map.serialize_entry(op, v)?;
            }
            BtNodeKind::Retry(v) | BtNodeKind::RetryTicks(v) | BtNodeKind::RepeatN(v) => {
                map.serialize_entry(op, v)?;
            }
            BtNodeKind::RepeatWhile(v) | BtNodeKind::DoWhile(v) => map.serialize_entry(op, v)?,
            BtNodeKind::RepeatUntil(v) => map.serialize_entry(op, v)?,
            BtNodeKind::ParallelJoin(v) => map.serialize_entry(op, v)?,
        }
        map.end()
    }
}

fn set_kind<E: de::Error>(slot: &mut Option<BtNodeKind>, next: BtNodeKind) -> Result<(), E> {
    if let Some(prev) = slot {
        return Err(E::custom(format!(
            "node must specify exactly one operator, found both `{}` and `{}`",
            prev.operator_name(),
            next.operator_name()
        )));
    }
    *slot = Some(next);
    Ok(())
}

struct NodeVisitor;

impl<'de> Visitor<'de> for NodeVisitor {
    type Value = BtNodeSpec;

    fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("a behavior tree node object with one operator and optional `label`/`with`")
    }

    #[allow(clippy::too_many_lines)]
    fn visit_map<A: MapAccess<'de>>(self, mut map: A) -> Result<Self::Value, A::Error> {
        let mut label = None;
        let mut with = None;
        let mut kind = None;

        while let Some(key) = map.next_key::<String>()? {
            match key.as_str() {
                "label" => {
                    if label.is_some() {
                        return Err(de::Error::duplicate_field("label"));
                    }
                    label = map.next_value()?;
                }
                "with" => {
                    if with.is_some() {
                        return Err(de::Error::duplicate_field("with"));
                    }
                    with = map.next_value()?;
                }
                "condition" => {
                    set_kind(&mut kind, BtNodeKind::Condition(map.next_value()?))?;
                }
                "action" => set_kind(&mut kind, BtNodeKind::Action(map.next_value()?))?,
                "try_action" => {
                    set_kind(&mut kind, BtNodeKind::TryAction(map.next_value()?))?;
                }
                "action_async" => {
                    set_kind(&mut kind, BtNodeKind::ActionAsync(map.next_value()?))?;
                }
                "try_action_async" => {
                    set_kind(&mut kind, BtNodeKind::TryActionAsync(map.next_value()?))?;
                }
                "sub" => set_kind(&mut kind, BtNodeKind::Sub(map.next_value()?))?,
                "sequence" => {
                    set_kind(&mut kind, BtNodeKind::Sequence(map.next_value()?))?;
                }
                "sequence_mem" => {
                    set_kind(&mut kind, BtNodeKind::SequenceMem(map.next_value()?))?;
                }
                "sequence_threshold" => {
                    set_kind(&mut kind, BtNodeKind::SequenceThreshold(map.next_value()?))?;
                }
                "fallback" | "selector" => {
                    set_kind(&mut kind, BtNodeKind::Fallback(map.next_value()?))?;
                }
                "fallback_mem" => {
                    set_kind(&mut kind, BtNodeKind::FallbackMem(map.next_value()?))?;
                }
                "random_fallback" => {
                    set_kind(&mut kind, BtNodeKind::RandomFallback(map.next_value()?))?;
                }
                "decision" => {
                    set_kind(&mut kind, BtNodeKind::Decision(map.next_value()?))?;
                }
                "guard" => set_kind(&mut kind, BtNodeKind::Guard(map.next_value()?))?,
                "switch" => set_kind(&mut kind, BtNodeKind::Switch(map.next_value()?))?,
                "invert" => set_kind(&mut kind, BtNodeKind::Invert(map.next_value()?))?,
                "force_success" => {
                    set_kind(&mut kind, BtNodeKind::ForceSuccess(map.next_value()?))?;
                }
                "force_failure" => {
                    set_kind(&mut kind, BtNodeKind::ForceFailure(map.next_value()?))?;
                }
                "run_once" => {
                    set_kind(&mut kind, BtNodeKind::RunOnce(map.next_value()?))?;
                }
                "cooldown" => {
                    set_kind(&mut kind, BtNodeKind::Cooldown(map.next_value()?))?;
                }
                "retry" => set_kind(&mut kind, BtNodeKind::Retry(map.next_value()?))?,
                "retry_ticks" => {
                    set_kind(&mut kind, BtNodeKind::RetryTicks(map.next_value()?))?;
                }
                "retry_until_success" => {
                    set_kind(&mut kind, BtNodeKind::RetryUntilSuccess(map.next_value()?))?;
                }
                "retry_until_failure" => {
                    set_kind(&mut kind, BtNodeKind::RetryUntilFailure(map.next_value()?))?;
                }
                "repeat_n" => {
                    set_kind(&mut kind, BtNodeKind::RepeatN(map.next_value()?))?;
                }
                "repeat_while" => {
                    set_kind(&mut kind, BtNodeKind::RepeatWhile(map.next_value()?))?;
                }
                "repeat_until" => {
                    set_kind(&mut kind, BtNodeKind::RepeatUntil(map.next_value()?))?;
                }
                "do_while" => {
                    set_kind(&mut kind, BtNodeKind::DoWhile(map.next_value()?))?;
                }
                "delay_async" => {
                    set_kind(&mut kind, BtNodeKind::DelayAsync(map.next_value()?))?;
                }
                "timeout" => {
                    set_kind(&mut kind, BtNodeKind::Timeout(map.next_value()?))?;
                }
                "parallel_race" => {
                    set_kind(&mut kind, BtNodeKind::ParallelRace(map.next_value()?))?;
                }
                "parallel_join" => {
                    set_kind(&mut kind, BtNodeKind::ParallelJoin(map.next_value()?))?;
                }
                other => {
                    return Err(de::Error::custom(format!(
                        "unknown behavior tree operator or field `{other}`"
                    )));
                }
            }
        }

        let kind =
            kind.ok_or_else(|| de::Error::custom("behavior tree node is missing an operator key"))?;

        Ok(BtNodeSpec { label, with, kind })
    }
}

impl<'de> Deserialize<'de> for BtNodeSpec {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        deserializer.deserialize_map(NodeVisitor)
    }
}
