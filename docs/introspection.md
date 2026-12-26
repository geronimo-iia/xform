# Introspection & Observability

`xform` provides compile-time-opt-in structural introspection (`describe`, `serde`, `schema`, `derive`) and runtime `tracing` instrumentation (`tracing`).

## Feature Flags

| Feature | Implies | What it enables |
|---------|---------|-----------------|
| `describe` | `alloc` | `Describe`, `Descriptor`, `NodeKind`, `Named<T>`, `.named("...")`, `to_tree_string()`, `to_mermaid()` |
| `serde` | `describe` | `Serialize` / `Deserialize` on `Descriptor` and `NodeKind` |
| `schema` | `serde` | `Descriptor::params_schema` via `schemars::JsonSchema` + `serde_json` |
| `derive` | `describe` | `#[derive(Describe)]` proc-macro from `xform-derive` |
| `tracing` | — | `Traced<N>`, `TracedReducer<R>`, and `AsyncTraced<N>` (when `async-nodes` is also enabled) |

`describe` works in `#![no_std]` + `alloc` environments with zero extra dependencies.

## `Describe` and `Descriptor`

```rust
pub trait Describe {
    fn describe(&self) -> Descriptor;
}
```

Every `Descriptor` captures:

- `name: Cow<'static, str>` — human-readable node or stage name (overridable via `Named<T>`).
- `kind: NodeKind` — `Stateless`, `Stateful`, `Terminating`, `Composite`, `Decorator`, or `FanOut`.
- `diagnostic_input`, `diagnostic_output`, `diagnostic_state: Option<Cow<'static, str>>` — `core::any::type_name` strings strictly for human debugging.
- `params_schema: Option<serde_json::Value>` *(feature `schema`)* — JSON Schema generated via `schemars::schema_for!`.
- `children: Vec<Descriptor>` — recursive child descriptors for `Compose`, decorators, and BT composites.

> **Stability note:** `diagnostic_*` fields carry `core::any::type_name`, whose format is not guaranteed stable across Rust compiler versions. Never use `diagnostic_*` as canonical wire or schema keys — use explicit `name` strings and `params_schema` instead.

All built-in transducers (including `Compose`), sinks, leaves, decorators, composites, and bridges implement `Describe`. For dynamic dispatch inside BT composites (`Sequence`, `Selector`, `Parallel`, etc.), custom `Node` / `AsyncNode` types should override `describe_node(&self)` to delegate to `self.describe()`.

## Naming Closures with `Named<T>`

Closures cannot implement `Describe` directly, so `TransducerExt::named` and `NodeExt::named` wrap any transducer or node in `Named<T>`, forwarding execution transparently while overriding `Descriptor::name`:

```rust
use xform::prelude::*;

let pipeline = Filter(|x: &i32| *x > 0)
    .named("positive_only")
    .then(Map(|x: i32| x * 2).named("double"));

let desc = pipeline.describe();
println!("{}", desc.to_tree_string());
```

## Tree & Mermaid Rendering

`Descriptor` includes two zero-dependency renderers:

- **`Descriptor::to_tree_string(&self) -> String`** — renders a Unicode box-drawing hierarchy (`├──` / `└──`).
- **`Descriptor::to_mermaid(&self) -> String`** — renders a valid Mermaid `flowchart TD` diagram with escaped node labels.

Example output from [`examples/07_introspection.rs`](../examples/07_introspection.rs):

```text
ReactiveSequence [Composite]
├── ThermalGuard [Stateless]
└── Selector [Composite]
    ├── nominal_temp [Stateless]
    └── engage_cooling_fan [Stateful]
```

## JSON Schema Export (`schema`) and `#[derive(Describe)]` (`derive`)

Enable `derive` (and optionally `schema`) to generate `Describe` implementations on custom structs:

```rust
use schemars::JsonSchema;
use xform::prelude::*;

#[derive(JsonSchema)]
struct GainConfig {
    factor: f64,
}

#[derive(Describe)]
#[describe(name = "GainStage", kind = "Stateless", config = "GainConfig")]
struct GainStage;

let desc = GainStage.describe();
assert_eq!(desc.name, "GainStage");
assert!(desc.params_schema.is_some());
```

Supported `#[describe(...)]` keys:

- `name = "..."` — overrides the default name (the Rust type identifier).
- `kind = "..."` — one of `"Stateless"`, `"Stateful"`, `"Terminating"`, `"Composite"`, `"Decorator"`, `"FanOut"` (defaults to `"Stateless"`).
- `config = "MyConfig"` — populates `params_schema` via `schemars::schema_for!(MyConfig)` when `schema` is enabled.

## Runtime Tracing (`tracing`)

Under `feature = "tracing"`, three lightweight wrappers emit `debug` spans and `trace` events with zero overhead when the feature is disabled:

- **`Traced::new("label", node)`** — wraps a synchronous `Node`, emitting `xform.node.step` spans and recording the `Outcome` variant (`running`, `success`, `failure`, `interrupted`).
- **`AsyncTraced::new("label", node)`** *(requires `async-nodes`)* — instruments `AsyncNode` futures via `tracing::Instrument`.
- **`TracedReducer::new("label", reducer)`** — wraps any `Reducer` / composed transducer pipeline, emitting `xform.reducer.step` and `xform.reducer.complete` spans.
