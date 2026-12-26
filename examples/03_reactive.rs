//! Reactive streams: `TransducerReactive`, `TimedInput` (`Debounce` & `Throttle`), and
//! error recovery.
//!
//! Run: `cargo run --example 03_reactive`

use xform::prelude::*;

fn main() {
    // ── 1. TransducerReactive: adapt any composed transducer pipeline into ReactiveStep ──
    let pipeline = Filter(|x: &i32| *x > 0)
        .then(Map(|x: i32| x * 10))
        .apply(Collect::new());

    let stream: Vec<Result<i32, &'static str>> =
        vec![Ok(-5), Ok(2), Ok(4), Err("sensor disconnected"), Ok(6)];

    // Default error handler preserves accumulated items before the error
    let recovered = reactive_transduce(TransducerReactive::new(pipeline), stream.clone());
    println!("TransducerReactive (default on_error): {recovered:?}");

    // Custom error handler can inspect the error and append a sentinel or log
    let with_sentinel = reactive_transduce(
        TransducerReactive::with_on_error(
            Filter(|x: &i32| *x > 0)
                .then(Map(|x: i32| format!("val={x}")))
                .apply(Collect::new()),
            |mut log: Vec<String>, err: &str| {
                log.push(format!("RECOVERED({err})"));
                log
            },
        ),
        stream,
    );
    println!("TransducerReactive (custom on_error):  {with_sentinel:?}");

    // ── 2. Pure TimedInput<A> with Debounce (runtime-agnostic, deterministic) ──
    // Emit latest value only after 2 quiet ticks; trailing value flushes on complete().
    let events = vec![
        TimedInput::Value("a"),
        TimedInput::Value("ab"),
        TimedInput::Tick,
        TimedInput::Value("abc"), // resets quiet counter
        TimedInput::Tick,
        TimedInput::Tick,         // 2 quiet ticks → emits "abc"
        TimedInput::Value("xyz"), // flushed on stream end
    ];
    let debounced = transduce(Debounce::new(2).apply(Collect::new()), events);
    println!("Debounce(2 ticks):                     {debounced:?}");

    // ── 3. Pure TimedInput<A> with Throttle ──
    // Emit immediately, then suppress further values for 2 ticks.
    let burst = vec![
        TimedInput::Value(1), // emitted
        TimedInput::Value(2), // suppressed
        TimedInput::Tick,
        TimedInput::Value(3), // still suppressed (1/2 ticks)
        TimedInput::Tick,
        TimedInput::Value(4), // cooldown expired → emitted
    ];
    let throttled = transduce(Throttle::new(2).apply(Collect::new()), burst);
    println!("Throttle(2 ticks):                     {throttled:?}");
}
