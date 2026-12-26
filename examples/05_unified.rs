//! Flagship unified example: zero-glue single-pass composition of transducers, behavior trees,
//! `UnitStep`, and reactive error recovery.
//!
//! Scenario: a sensor emits raw `Result<i32, &str>` readings.
//! 1. Transducer layer normalises (`×10`) and rejects spikes (`<= 500`) in one fused pass.
//! 2. `UnitStep` computes a moving delta and suppresses duplicate consecutive readings.
//! 3. `BtReducer::continuous` feeds each conditioned reading directly into a behavior tree
//!    whose guard reuses `Filter::into_condition()` (zero per-item `transduce(..., [raw])` or
//!    `Sequence::new` re-allocation).
//! 4. `TransducerReactive` drives the whole fused reducer over a `Result` stream with clean
//!    error recovery.
//!
//! Run: `cargo run --example 05_unified`

use xform::prelude::*;

fn main() {
    // Shared predicate value: used as a BT Condition via `Filter::into_condition`
    let high_reading = Filter(|v: &i32| *v > 300);

    // Behavior tree: if reading > 300 raise an alarm, else log normal reading.
    let alarm_tree: Selector<i32, Vec<String>> = selector![
        sequence![
            high_reading.into_condition::<Vec<String>>(),
            action(|mut log: Vec<String>, v: i32| {
                log.push(format!("ALARM at {v}"));
                Outcome::Success(log)
            }),
        ],
        action(|mut log: Vec<String>, v: i32| {
            log.push(format!("normal reading: {v}"));
            Outcome::Success(log)
        }),
    ];

    // UnitStep lifts a UnitResult-returning state machine into a Transducer:
    // suppresses unchanged consecutive readings via UnitResult::Silent.
    let dedupe_step = UnitStep::with_default(|last: Option<i32>, v: i32| {
        if last == Some(v) {
            UnitResult::<_, _, UnitError>::Silent(last)
        } else {
            UnitResult::Emit(Some(v), v)
        }
    });

    // Single-pass zero-glue pipeline:
    //   Map(×10) → Filter(<=500) → UnitStep(dedupe) → BtReducer::continuous(alarm_tree)
    let fused_reducer = Map(|raw: i32| raw * 10)
        .then(Filter(|v: &i32| *v <= 500))
        .then(dedupe_step)
        .apply(BtReducer::continuous(alarm_tree));

    // Wrap the fused reducer in TransducerReactive for stream error recovery.
    let reactive =
        TransducerReactive::with_on_error(fused_reducer, |mut log: Vec<String>, err: &str| {
            log.push(format!("sensor error: {err}"));
            log
        });

    // raw=60 → ×10=600 → spike (>500), filtered out
    // raw=20 → ×10=200 → normal reading
    // raw=20 → ×10=200 → duplicate suppressed by UnitStep::Silent
    // raw=40 → ×10=400 → ALARM (>300)
    // Err    → sensor fault, reactive pipeline stops cleanly with log preserved
    // raw=10 → never reached
    let stream: Vec<Result<i32, &str>> =
        vec![Ok(60), Ok(20), Ok(20), Ok(40), Err("CRC mismatch"), Ok(10)];

    let log = reactive_transduce(reactive, stream);
    println!("Event log:");
    for entry in &log {
        println!("  {entry}");
    }
    assert_eq!(
        log,
        vec![
            "normal reading: 200",
            "ALARM at 400",
            "sensor error: CRC mismatch",
        ]
    );
}
