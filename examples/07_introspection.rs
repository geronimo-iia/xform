//! Unified introspection: `Describe`, `.named("...")`, ASCII tree rendering, Mermaid export,
//! and `schemars` JSON Schema generation.
//!
//! Features required: `describe`, `schema`
//! Run: `cargo run --example 07_introspection --features "describe,schema"`

use schemars::JsonSchema;
use xform::prelude::*;

/// Configuration parameters for a custom threshold node, exported as JSON Schema.
#[derive(Debug, Clone, JsonSchema)]
#[allow(dead_code)]
struct ThresholdConfig {
    /// Upper threshold above which an alert triggers.
    limit: f64,
    /// Number of consecutive ticks required before firing.
    hysteresis_ticks: u32,
}

/// Custom behavior tree node implementing `Describe` with a `schemars` parameter schema.
struct ThermalGuard {
    config: ThresholdConfig,
}

impl Describe for ThermalGuard {
    fn describe(&self) -> Descriptor {
        Descriptor::new("ThermalGuard", NodeKind::Stateless)
            .with_diagnostic_input("f64")
            .with_diagnostic_state("()")
            .with_schema_for::<ThresholdConfig>()
    }
}

impl Node<f64> for ThermalGuard {
    type State = ();

    fn init(&self) {}

    fn step(&mut self, (): (), temp: f64) -> Outcome<()> {
        if temp <= self.config.limit {
            Outcome::Success(())
        } else {
            Outcome::Failure(())
        }
    }

    fn describe_node(&self) -> Descriptor {
        self.describe()
    }
}

fn main() {
    // ── 1. Describing a composed transducer pipeline with `.named(...)` ──
    let pipeline = Filter(|x: &f64| x.is_finite())
        .named("drop_non_finite")
        .then(Map(|x: f64| x * 1.8 + 32.0).named("celsius_to_fahrenheit"))
        .then(Named::new("batch_4", Chunk::new(4)));

    let pipe_desc = pipeline.describe();
    println!(
        "=== Transducer Pipeline (Tree) ===\n{}\n",
        pipe_desc.to_tree_string()
    );

    // ── 2. Describing a behavior tree with custom `Describe` + named closures ──
    let tree: ReactiveSequence<f64, ()> = reactive_sequence![
        ThermalGuard {
            config: ThresholdConfig {
                limit: 85.0,
                hysteresis_ticks: 3,
            },
        },
        selector![
            condition(|t: &f64| *t < 60.0).named("nominal_temp"),
            action(|(), _| Outcome::Success(())).named("engage_cooling_fan"),
        ],
    ];

    let tree_desc = tree.describe();
    println!(
        "=== Behavior Tree (Tree) ===\n{}\n",
        tree_desc.to_tree_string()
    );
    println!(
        "=== Behavior Tree (Mermaid) ===\n{}\n",
        tree_desc.to_mermaid()
    );

    // ── 3. JSON export including `schemars` params_schema ──
    let json = serde_json::to_string_pretty(&tree_desc).expect("Descriptor serializes to JSON");
    println!("=== Descriptor JSON (with params_schema) ===\n{json}");
}
