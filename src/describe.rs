//! Unified introspection: `Describe`, `Descriptor`, `NodeKind`, `Named<T>`, and tree/Mermaid
//! rendering (feature `describe`).

use alloc::borrow::Cow;
use alloc::format;
use alloc::string::String;
use alloc::vec::Vec;
use core::any::type_name;
use core::fmt::Write as _;

#[cfg(feature = "async-nodes")]
use crate::async_node::AsyncNode;
use crate::node::{Node, Outcome};
use crate::reducer::{Reducer, Step};
use crate::transducer::Transducer;

/// Structural category of a described transducer, sink, or behavior tree node.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub enum NodeKind {
    /// Stateless transformation or pure leaf (e.g. `Map`, `Filter`, `Condition`, `AlwaysSucceed`).
    Stateless,
    /// Stateful transformation, leaf, or sink (e.g. `Scan`, `Wait`, `Action`, `Collect`, `Fold`).
    Stateful,
    /// Early-terminating operator or sink (e.g. `Take`, `TakeWhile`, `First`).
    Terminating,
    /// Composite combining multiple child stages or nodes (e.g. `Compose`, `Sequence`, `Selector`, `Parallel`).
    Composite,
    /// Decorator transforming outcome, timing, or state of an inner node (e.g. `Inverter`, `Repeat`, `Retry`).
    Decorator,
    /// Fan-out reducer or node dispatching to multiple downstream targets (e.g. `ZipReducer`).
    FanOut,
}

impl NodeKind {
    const fn label(self) -> &'static str {
        match self {
            NodeKind::Stateless => "Stateless",
            NodeKind::Stateful => "Stateful",
            NodeKind::Terminating => "Terminating",
            NodeKind::Composite => "Composite",
            NodeKind::Decorator => "Decorator",
            NodeKind::FanOut => "FanOut",
        }
    }
}

/// Recursive introspection descriptor for any `xform` transducer, sink, or behavior tree node.
///
/// The `diagnostic_*` fields carry `core::any::type_name` strings strictly for debugging and
/// human inspection — never rely on them as stable wire or schema identifiers.
#[derive(Debug, Clone, PartialEq, Eq)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub struct Descriptor {
    /// Human-readable name of this node or stage (overridable via [`Named`]).
    pub name: Cow<'static, str>,
    /// Structural category of this node or stage.
    pub kind: NodeKind,
    /// Diagnostic-only input type name (unstable across compiler versions).
    #[cfg_attr(
        feature = "serde",
        serde(default, skip_serializing_if = "Option::is_none")
    )]
    pub diagnostic_input: Option<Cow<'static, str>>,
    /// Diagnostic-only output type name (unstable across compiler versions).
    #[cfg_attr(
        feature = "serde",
        serde(default, skip_serializing_if = "Option::is_none")
    )]
    pub diagnostic_output: Option<Cow<'static, str>>,
    /// Diagnostic-only state type name (unstable across compiler versions).
    #[cfg_attr(
        feature = "serde",
        serde(default, skip_serializing_if = "Option::is_none")
    )]
    pub diagnostic_state: Option<Cow<'static, str>>,
    /// Optional JSON Schema for this node's configuration parameters (feature `schema`).
    #[cfg(feature = "schema")]
    #[cfg_attr(
        feature = "serde",
        serde(default, skip_serializing_if = "Option::is_none")
    )]
    pub params_schema: Option<serde_json::Value>,
    /// Child descriptors for composites, decorators, and composed pipelines.
    #[cfg_attr(feature = "serde", serde(default))]
    pub children: Vec<Descriptor>,
}

impl Descriptor {
    /// Create a new `Descriptor` with the given `name` and [`NodeKind`].
    #[must_use]
    pub fn new(name: impl Into<Cow<'static, str>>, kind: NodeKind) -> Self {
        Self {
            name: name.into(),
            kind,
            diagnostic_input: None,
            diagnostic_output: None,
            diagnostic_state: None,
            #[cfg(feature = "schema")]
            params_schema: None,
            children: Vec::new(),
        }
    }

    /// Attach a diagnostic-only input type name.
    #[must_use]
    pub fn with_diagnostic_input(mut self, ty: impl Into<Cow<'static, str>>) -> Self {
        self.diagnostic_input = Some(ty.into());
        self
    }

    /// Attach a diagnostic-only output type name.
    #[must_use]
    pub fn with_diagnostic_output(mut self, ty: impl Into<Cow<'static, str>>) -> Self {
        self.diagnostic_output = Some(ty.into());
        self
    }

    /// Attach a diagnostic-only state type name.
    #[must_use]
    pub fn with_diagnostic_state(mut self, ty: impl Into<Cow<'static, str>>) -> Self {
        self.diagnostic_state = Some(ty.into());
        self
    }

    /// Attach child descriptors for composites, decorators, or pipelines.
    #[must_use]
    pub fn with_children(mut self, children: Vec<Descriptor>) -> Self {
        self.children = children;
        self
    }

    /// Attach a pre-built JSON Schema value for configuration parameters (feature `schema`).
    #[cfg(feature = "schema")]
    #[must_use]
    pub fn with_params_schema(mut self, schema: serde_json::Value) -> Self {
        self.params_schema = Some(schema);
        self
    }

    /// Generate and attach a JSON Schema for parameter type `T` using `schemars` (feature `schema`).
    #[cfg(feature = "schema")]
    #[must_use]
    pub fn with_schema_for<T: schemars::JsonSchema>(self) -> Self {
        self.with_params_schema(schema_for_type::<T>())
    }

    /// Diagnostic fallback descriptor for custom `Node`/`AsyncNode` types that do not override
    /// `describe_node`.
    pub(crate) fn fallback_node<N: ?Sized, Stim, S>() -> Self {
        let short = short_type_name(type_name::<N>());
        Self::new(short, NodeKind::Stateful)
            .with_diagnostic_input(type_name::<Stim>())
            .with_diagnostic_state(type_name::<S>())
    }

    /// Render this descriptor hierarchy as a Unicode box-drawing tree (`├──` / `└──`).
    #[must_use]
    pub fn to_tree_string(&self) -> String {
        let mut out = String::new();
        let _ = write!(out, "{} [{}]", self.name, self.kind.label());
        write_tree_children(&mut out, &self.children, "");
        out
    }

    /// Render this descriptor hierarchy as a Mermaid `flowchart TD` diagram.
    ///
    /// Quotes and square brackets in node names are escaped for valid Mermaid syntax.
    #[must_use]
    pub fn to_mermaid(&self) -> String {
        let mut out = String::from("flowchart TD");
        let mut next_id = 0usize;
        write_mermaid_node(&mut out, self, None, &mut next_id);
        out
    }
}

fn short_type_name(full: &'static str) -> &'static str {
    let base = full.split('<').next().unwrap_or(full);
    base.rsplit("::").next().unwrap_or(base)
}

fn write_tree_children(out: &mut String, children: &[Descriptor], prefix: &str) {
    let len = children.len();
    for (idx, child) in children.iter().enumerate() {
        let is_last = idx + 1 == len;
        let branch = if is_last { "└── " } else { "├── " };
        let _ = write!(
            out,
            "\n{prefix}{branch}{} [{}]",
            child.name,
            child.kind.label()
        );
        if !child.children.is_empty() {
            let next_prefix = if is_last {
                format!("{prefix}    ")
            } else {
                format!("{prefix}│   ")
            };
            write_tree_children(out, &child.children, &next_prefix);
        }
    }
}

fn escape_mermaid_label(raw: &str) -> String {
    let mut escaped = String::with_capacity(raw.len());
    for ch in raw.chars() {
        match ch {
            '"' => escaped.push_str("&quot;"),
            '[' => escaped.push_str("&#91;"),
            ']' => escaped.push_str("&#93;"),
            '\n' => escaped.push(' '),
            '\r' => {}
            other => escaped.push(other),
        }
    }
    escaped
}

fn write_mermaid_node(
    out: &mut String,
    desc: &Descriptor,
    parent_id: Option<usize>,
    next_id: &mut usize,
) {
    let id = *next_id;
    *next_id += 1;
    let label = escape_mermaid_label(&desc.name);
    let _ = write!(out, "\n    n{id}[\"{label} ({})\"]", desc.kind.label());
    if let Some(parent) = parent_id {
        let _ = write!(out, "\n    n{parent} --> n{id}");
    }
    for child in &desc.children {
        write_mermaid_node(out, child, Some(id), next_id);
    }
}

/// Generate a `serde_json::Value` JSON Schema for type `T` via `schemars`.
#[cfg(feature = "schema")]
#[must_use]
pub(crate) fn schema_for_type<T: schemars::JsonSchema>() -> serde_json::Value {
    schemars::schema_for!(T).to_value()
}

/// Unified introspection trait for transducers, sinks, and behavior tree nodes.
///
/// Built-in transducers, sinks, leaves, decorators, and composites implement `Describe`
/// automatically. Custom types can implement `Describe` manually or via `#[derive(Describe)]`
/// (feature `derive`).
///
/// To expose a custom `Describe` implementation through dynamic dispatch inside composites
/// (`Sequence`, `Selector`, `Parallel`, etc.), override [`Node::describe_node`] (or
/// `AsyncNode::describe_node`) to delegate to `self.describe()`.
pub trait Describe {
    /// Produce a [`Descriptor`] capturing this component's name, kind, diagnostic types,
    /// optional parameter schema, and child hierarchy.
    fn describe(&self) -> Descriptor;
}

/// Wrapper attaching a human-readable `name` to any transducer, reducer, or node
/// (including closures) while forwarding execution transparently.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Named<T> {
    /// Human-readable name reported by [`Describe::describe`].
    pub name: Cow<'static, str>,
    /// Wrapped transducer, reducer, or behavior tree node.
    pub inner: T,
}

impl<T> Named<T> {
    /// Attach `name` to `inner`.
    pub fn new(name: impl Into<Cow<'static, str>>, inner: T) -> Self {
        Self {
            name: name.into(),
            inner,
        }
    }

    /// Consume the wrapper and return the inner value.
    pub fn into_inner(self) -> T {
        self.inner
    }
}

impl<T: Describe> Describe for Named<T> {
    fn describe(&self) -> Descriptor {
        let mut desc = self.inner.describe();
        desc.name.clone_from(&self.name);
        desc
    }
}

impl<A, B, T: Transducer<A, B>> Transducer<A, B> for Named<T> {
    type Reducer<R: Reducer<A>> = T::Reducer<R>;

    fn apply<R: Reducer<A>>(self, inner: R) -> Self::Reducer<R> {
        self.inner.apply(inner)
    }
}

impl<A, R: Reducer<A>> Reducer<A> for Named<R> {
    type Result = R::Result;

    fn init(&self) -> R::Result {
        self.inner.init()
    }

    fn step(&mut self, acc: R::Result, input: A) -> Step<R::Result> {
        self.inner.step(acc, input)
    }

    fn complete(&mut self, acc: R::Result) -> R::Result {
        self.inner.complete(acc)
    }
}

impl<Stim, N: Node<Stim>> Node<Stim> for Named<N> {
    type State = N::State;

    fn init(&self) -> N::State {
        self.inner.init()
    }

    fn step(&mut self, state: N::State, input: Stim) -> Outcome<N::State> {
        self.inner.step(state, input)
    }

    fn reset(&mut self) {
        self.inner.reset();
    }

    fn interrupt(&mut self) {
        self.inner.interrupt();
    }

    fn describe_node(&self) -> Descriptor {
        let mut desc = self.inner.describe_node();
        desc.name.clone_from(&self.name);
        desc
    }
}

#[cfg(feature = "async-nodes")]
impl<Stim: Send, N: AsyncNode<Stim>> AsyncNode<Stim> for Named<N> {
    type State = N::State;

    fn init(&self) -> impl core::future::Future<Output = N::State> + Send {
        self.inner.init()
    }

    fn step(
        &mut self,
        state: N::State,
        input: Stim,
    ) -> impl core::future::Future<Output = Outcome<N::State>> + Send {
        self.inner.step(state, input)
    }

    fn reset(&mut self) -> impl core::future::Future<Output = ()> + Send {
        self.inner.reset()
    }

    fn interrupt(&mut self) -> impl core::future::Future<Output = ()> + Send {
        self.inner.interrupt()
    }

    fn describe_node(&self) -> Descriptor {
        let mut desc = self.inner.describe_node();
        desc.name.clone_from(&self.name);
        desc
    }
}
