//! Static `::xform::bt!(...)` Rust macro source emitter for `build.rs` firmware builds.

use alloc::collections::BTreeMap;
use alloc::format;
use alloc::string::{String, ToString as _};
use core::fmt::Write as _;
use core::time::Duration;

use serde::de::Error as _;

use super::ast::{BtNodeKind, BtNodeSpec, BtSpec, DslKey};
use super::error::DslError;
use super::param::{ParamError, ParamValue};
use super::validate::CompileLimits;

/// Validates `spec`, inlines local `definitions`, and emits a self-contained `::xform::bt!(...)`
/// Rust expression targeting blackboard type `bb_ty` and error type `err_ty`.
///
/// Intended for `build.rs` code generation where a YAML or JSON mission file is compiled into a
/// zero-overhead static `bt!` tree (`include!(concat!(env!("OUT_DIR"), "/..."))`).
///
/// # Errors
///
/// Returns [`DslError`] if:
/// - `spec` fails [`BtSpec::validate`] under [`CompileLimits::default`].
/// - `bb_ty` or `err_ty` is empty.
/// - Any node carries a non-null `with` parameter payload (static `bt!` identifiers cannot
///   deserialize dynamic `with` payloads at macro expansion time).
/// - Any referenced leaf, condition, key projector, RNG, or external `sub` name is not a valid
///   Rust identifier or `::`-separated path.
/// - The tree contains `parallel_join`, whose split/merge closures and sub-blackboard types
///   `(B1, B2)` are not represented in [`BtSpec`].
pub fn emit_bt_macro_source(spec: &BtSpec, bb_ty: &str, err_ty: &str) -> Result<String, DslError> {
    spec.validate(&CompileLimits::default())?;

    let bb_ty = bb_ty.trim();
    if bb_ty.is_empty() {
        return Err(invalid_codegen(
            "root",
            "bt!",
            "blackboard type `bb_ty` must not be empty",
        ));
    }
    let err_ty = err_ty.trim();
    if err_ty.is_empty() {
        return Err(invalid_codegen(
            "root",
            "bt!",
            "error type `err_ty` must not be empty",
        ));
    }

    let mut out = String::new();
    let _ = writeln!(out, "::xform::bt!({bb_ty}, {err_ty} {{");
    emit_node(&spec.root, None, "root", &spec.definitions, 1, &mut out)?;
    out.push_str("\n})\n");
    Ok(out)
}

fn invalid_codegen(path: &str, operator: &str, msg: &str) -> DslError {
    DslError::InvalidParams {
        path: path.to_string(),
        operator: operator.to_string(),
        error: ParamError::custom(msg),
    }
}

fn reject_with(with: Option<&ParamValue>, path: &str, operator: &str) -> Result<(), DslError> {
    if let Some(val) = with
        && !matches!(val, ParamValue::Null)
    {
        return Err(invalid_codegen(
            path,
            operator,
            "static bt! codegen does not support `with` parameters; use parameterless Rust \
             function identifiers or compile at runtime with `BtRegistry`",
        ));
    }
    Ok(())
}

fn validate_rust_path(name: &str, path: &str, operator: &str) -> Result<(), DslError> {
    if name.is_empty() {
        return Err(invalid_codegen(
            path,
            operator,
            "operator identifier must not be empty",
        ));
    }
    let trimmed = name.strip_prefix("::").unwrap_or(name);
    if trimmed.is_empty() {
        return Err(invalid_codegen(
            path,
            operator,
            "operator identifier must not be bare `::`",
        ));
    }
    for seg in trimmed.split("::") {
        let mut chars = seg.chars();
        let Some(first) = chars.next() else {
            return Err(invalid_codegen(
                path,
                operator,
                &format!("invalid Rust path `{name}`"),
            ));
        };
        if !(first.is_ascii_alphabetic() || first == '_')
            || !chars.all(|c| c.is_ascii_alphanumeric() || c == '_')
        {
            return Err(invalid_codegen(
                path,
                operator,
                &format!("invalid Rust identifier `{name}`"),
            ));
        }
    }
    Ok(())
}

fn push_indent(out: &mut String, indent: usize) {
    for _ in 0..indent {
        out.push_str("    ");
    }
}

fn format_duration(dur: Duration) -> String {
    let secs = dur.as_secs();
    let nanos = dur.subsec_nanos();
    if nanos == 0 {
        format!("::core::time::Duration::from_secs({secs}u64)")
    } else if secs == 0 && nanos.is_multiple_of(1_000_000) {
        format!(
            "::core::time::Duration::from_millis({}u64)",
            nanos / 1_000_000
        )
    } else {
        format!("::core::time::Duration::new({secs}u64, {nanos}u32)")
    }
}

fn format_key(key: &DslKey) -> String {
    match key {
        DslKey::String(s) => format!("{s:?}"),
        DslKey::I64(n) => format!("{n}"),
        DslKey::Bool(b) => format!("{b}"),
    }
}

fn emit_list_children(
    children: &[BtNodeSpec],
    op: &str,
    path: &str,
    defs: &BTreeMap<String, BtNodeSpec>,
    indent: usize,
    out: &mut String,
) -> Result<(), DslError> {
    if children.is_empty() {
        out.push_str("[]");
        return Ok(());
    }
    out.push_str("[\n");
    for (i, child) in children.iter().enumerate() {
        emit_node(
            child,
            None,
            &format!("{path}.{op}[{i}]"),
            defs,
            indent + 1,
            out,
        )?;
        out.push_str(",\n");
    }
    push_indent(out, indent);
    out.push(']');
    Ok(())
}

fn emit_unary_child(
    child: &BtNodeSpec,
    child_path: &str,
    defs: &BTreeMap<String, BtNodeSpec>,
    indent: usize,
    out: &mut String,
) -> Result<(), DslError> {
    out.push('\n');
    emit_node(child, None, child_path, defs, indent + 1, out)?;
    out.push('\n');
    push_indent(out, indent);
    out.push(')');
    Ok(())
}

#[allow(clippy::too_many_lines)]
fn emit_node(
    node: &BtNodeSpec,
    inherited_label: Option<&str>,
    path: &str,
    defs: &BTreeMap<String, BtNodeSpec>,
    indent: usize,
    out: &mut String,
) -> Result<(), DslError> {
    let op = node.kind.operator_name();
    reject_with(node.with.as_ref(), path, op)?;

    let effective_label = node.label.as_deref().or(inherited_label);

    if let BtNodeKind::Sub(name) = &node.kind
        && let Some(def) = defs.get(name)
    {
        return emit_node(
            def,
            effective_label,
            &format!("{path}.sub[{name}]"),
            defs,
            indent,
            out,
        );
    }

    push_indent(out, indent);
    if let Some(lbl) = effective_label {
        let _ = write!(out, "[{lbl:?}] ");
    }

    match &node.kind {
        BtNodeKind::Condition(name)
        | BtNodeKind::Action(name)
        | BtNodeKind::TryAction(name)
        | BtNodeKind::ActionAsync(name)
        | BtNodeKind::TryActionAsync(name) => {
            validate_rust_path(name, path, op)?;
            let _ = write!(out, "{op}({name})");
        }

        BtNodeKind::Sub(name) => {
            validate_rust_path(name, path, "sub")?;
            let _ = write!(out, "sub({name}())");
        }

        BtNodeKind::Sequence(ch)
        | BtNodeKind::SequenceMem(ch)
        | BtNodeKind::Fallback(ch)
        | BtNodeKind::FallbackMem(ch) => {
            let _ = write!(out, "{op} ");
            emit_list_children(ch, op, path, defs, indent, out)?;
        }

        BtNodeKind::SequenceThreshold(s) => {
            let _ = write!(out, "sequence_threshold({}, ", s.k);
            emit_list_children(&s.children, op, path, defs, indent, out)?;
            out.push(')');
        }

        BtNodeKind::RandomFallback(s) => {
            reject_with(s.with.as_ref(), path, "random_fallback")?;
            validate_rust_path(&s.rng, path, "random_fallback")?;
            let _ = write!(out, "random_fallback({}, ", s.rng);
            emit_list_children(&s.children, op, path, defs, indent, out)?;
            out.push(')');
        }

        BtNodeKind::Decision(s) => {
            reject_with(s.with.as_ref(), path, "decision")?;
            validate_rust_path(&s.cond, path, "decision")?;
            let _ = writeln!(out, "decision(");
            push_indent(out, indent + 1);
            let _ = writeln!(out, "{},", s.cond);
            emit_node(
                &s.then,
                None,
                &format!("{path}.decision.then"),
                defs,
                indent + 1,
                out,
            )?;
            out.push_str(",\n");
            emit_node(
                &s.otherwise,
                None,
                &format!("{path}.decision.else"),
                defs,
                indent + 1,
                out,
            )?;
            out.push_str(",\n");
            push_indent(out, indent);
            out.push(')');
        }

        BtNodeKind::Guard(s) => {
            reject_with(s.with.as_ref(), path, "guard")?;
            validate_rust_path(&s.cond, path, "guard")?;
            let _ = write!(out, "guard({},", s.cond);
            emit_unary_child(&s.child, &format!("{path}.guard"), defs, indent, out)?;
        }

        BtNodeKind::Switch(s) => {
            validate_rust_path(&s.key, path, "switch")?;
            let _ = writeln!(out, "switch(");
            push_indent(out, indent + 1);
            let _ = writeln!(out, "{},", s.key);
            push_indent(out, indent + 1);
            if s.cases.is_empty() {
                out.push_str("{},\n");
            } else {
                out.push_str("{\n");
                for (key, arm) in &s.cases {
                    push_indent(out, indent + 2);
                    let _ = writeln!(out, "{} =>", format_key(key));
                    emit_node(
                        arm,
                        None,
                        &format!("{path}.switch[{key}]"),
                        defs,
                        indent + 3,
                        out,
                    )?;
                    out.push_str(",\n");
                }
                push_indent(out, indent + 1);
                out.push_str("},\n");
            }
            emit_node(
                &s.default,
                None,
                &format!("{path}.switch.default"),
                defs,
                indent + 1,
                out,
            )?;
            out.push_str(",\n");
            push_indent(out, indent);
            out.push(')');
        }

        BtNodeKind::Invert(c)
        | BtNodeKind::ForceSuccess(c)
        | BtNodeKind::ForceFailure(c)
        | BtNodeKind::RunOnce(c)
        | BtNodeKind::RetryUntilSuccess(c)
        | BtNodeKind::RetryUntilFailure(c) => {
            let _ = write!(out, "{op}(");
            emit_unary_child(c, &format!("{path}.{op}"), defs, indent, out)?;
        }

        BtNodeKind::Cooldown(s) | BtNodeKind::DelayAsync(s) | BtNodeKind::Timeout(s) => {
            let dur = format_duration(s.duration.as_duration());
            let _ = write!(out, "{op}({dur},");
            emit_unary_child(&s.child, &format!("{path}.{op}"), defs, indent, out)?;
        }

        BtNodeKind::Retry(s) | BtNodeKind::RetryTicks(s) | BtNodeKind::RepeatN(s) => {
            let _ = write!(out, "{op}({},", s.n);
            emit_unary_child(&s.child, &format!("{path}.{op}"), defs, indent, out)?;
        }

        BtNodeKind::RepeatWhile(s) => {
            reject_with(s.with.as_ref(), path, "repeat_while")?;
            validate_rust_path(&s.cond, path, "repeat_while")?;
            let _ = write!(out, "repeat_while({},", s.cond);
            emit_unary_child(&s.child, &format!("{path}.repeat_while"), defs, indent, out)?;
        }

        BtNodeKind::RepeatUntil(s) => {
            reject_with(s.with.as_ref(), path, "repeat_until")?;
            validate_rust_path(&s.cond, path, "repeat_until")?;
            let _ = write!(out, "repeat_until({},", s.cond);
            emit_unary_child(&s.child, &format!("{path}.repeat_until"), defs, indent, out)?;
        }

        BtNodeKind::DoWhile(s) => {
            reject_with(s.with.as_ref(), path, "do_while")?;
            validate_rust_path(&s.cond, path, "do_while")?;
            out.push_str("do_while(\n");
            emit_node(
                &s.child,
                None,
                &format!("{path}.do_while"),
                defs,
                indent + 1,
                out,
            )?;
            out.push_str(",\n");
            push_indent(out, indent + 1);
            let _ = writeln!(out, "{},", s.cond);
            push_indent(out, indent);
            out.push(')');
        }

        BtNodeKind::ParallelRace(ch) => {
            out.push_str("parallel_race(");
            emit_list_children(ch, op, path, defs, indent, out)?;
            out.push(')');
        }

        BtNodeKind::ParallelJoin(_) => {
            return Err(invalid_codegen(
                path,
                "parallel_join",
                "static bt! codegen cannot emit `parallel_join` because sub-blackboard types \
                 and split/merge closures are not represented in `BtSpec`",
            ));
        }
    }

    Ok(())
}
