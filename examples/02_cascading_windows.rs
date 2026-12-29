//! Example 02: Multi-stage cascading windows (`flat_map => filter => chunk => scan => reduce`)
//! and `take(N)` short-circuit flushing.

use xform::{SyncTransducer, xform};

#[derive(Debug)]
struct TelemetryFrame {
    sensor_id: u8,
    readings: Vec<i32>,
}

fn main() {
    let frames = vec![
        TelemetryFrame {
            sensor_id: 1,
            readings: vec![10, -5, 20, 30],
        },
        TelemetryFrame {
            sensor_id: 2,
            readings: vec![15, 25, -1],
        },
        TelemetryFrame {
            sensor_id: 3,
            readings: vec![40, 50],
        },
    ];

    // Unpack frames -> drop negative noise -> batch into windows of 3 -> compute running
    // window-average delta via `scan` -> emit final summary tuple on cascading flush via `reduce`.
    let telemetry = xform!(TelemetryFrame {
        ["unpack"]  flat_map(|f| f.readings.into_iter().map(move |r| (f.sensor_id, r))) =>
        ["valid"]   filter(|(_, r)| *r >= 0) =>
        ["values"]  map(|(_, r)| r) =>
        ["window"]  chunk(3) =>
        ["running"] scan(0_i32, |running_sum, batch| {
            let batch_sum: i32 = batch.into_iter().sum();
            *running_sum += batch_sum;
            (*running_sum, batch_sum)
        }) =>
        ["summary"] reduce((0_usize, 0_i32), |acc, (_running, batch_sum)| {
            acc.0 += 1;
            acc.1 += batch_sum;
        }) =>
    });

    let summary = telemetry.collect_sync(frames).unwrap();
    // Valid readings: [10, 20, 30, 15, 25, 40, 50] -> chunks: [10,20,30], [15,25,40], [50] (partial!)
    // Total chunks = 3, total sum = 190.
    println!("telemetry summary (windows, total): {summary:?}");
    assert_eq!(summary, vec![(3, 190)]);

    // `take(N)` signals `StepFlow::SourceDone`, which still flushes downstream `reduce` cleanly!
    let top_three = xform!(i32 {
        ["first_3"] take(3) =>
        ["sum"]     reduce(0_i32, |acc, x| *acc += x) =>
    });
    let result = top_three.collect_sync([10, 20, 30, 40, 50]).unwrap();
    println!("take(3) => reduce sum: {result:?}");
    assert_eq!(result, vec![60]);
}
