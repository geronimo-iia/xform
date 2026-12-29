use core::time::Duration;

use tokio::sync::mpsc;
use tokio_util::sync::CancellationToken;
use xform::bt::{BtStatus, Tick};
use xform::{AsyncTransducer, StopReason, bt, xform};

use super::helpers::tick_async_once;

#[derive(Debug, Clone, PartialEq, Eq)]
struct Mission {
    dirty: bool,
    steps: Vec<&'static str>,
    winner: &'static str,
}

#[tokio::test(start_paused = true)]
async fn virtual_clock_cooldown_and_delay_async() {
    let mut tree = bt!(u32 {
        ["gated"] cooldown(
            Duration::from_secs(1),
            ["wait"] delay_async(
                Duration::from_millis(250),
                action(|n| {
                    *n += 1;
                    BtStatus::Success
                }),
            ),
        )
    });

    let t0 = tokio::time::Instant::now();

    // First tick sleeps 250ms, succeeds, and arms the 1s cooldown at t = 250ms.
    let first = tick_async_once(&mut tree, 0).await.unwrap();
    assert_eq!(first, Tick::ok(1));
    assert_eq!(t0.elapsed(), Duration::from_millis(250));

    // Immediate second tick is rejected by cooldown without incurring the 250ms delay.
    let second = tick_async_once(&mut tree, 1).await.unwrap();
    assert_eq!(second, Tick::fail(1));
    assert_eq!(t0.elapsed(), Duration::from_millis(250));

    // Advance 999ms: still inside the 1s cooldown window.
    tokio::time::advance(Duration::from_millis(999)).await;
    let third = tick_async_once(&mut tree, 1).await.unwrap();
    assert_eq!(third, Tick::fail(1));

    // Advance 1ms more (total 1000ms since last success): cooldown expires, delay runs again.
    tokio::time::advance(Duration::from_millis(1)).await;
    let fourth = tick_async_once(&mut tree, 1).await.unwrap();
    assert_eq!(fourth, Tick::ok(2));
    assert_eq!(t0.elapsed(), Duration::from_millis(1_500));
}

#[tokio::test(start_paused = true)]
async fn timeout_rolls_back_partial_mutations_and_preserves_success() {
    let mut tree = bt!(Mission, &'static str {
        ["bounded"] timeout(
            Duration::from_millis(50),
            sequence [
                action(|m| {
                    m.dirty = true;
                    m.steps.push("pre");
                    BtStatus::Success
                }),
                try_action_async(|mut m| async move {
                    if m.winner == "err" {
                        return Err("boom");
                    }
                    let wait = if m.winner == "fast" {
                        Duration::from_millis(10)
                    } else {
                        Duration::from_millis(200)
                    };
                    tokio::time::sleep(wait).await;
                    m.steps.push("post");
                    Ok(Tick::ok(m))
                }),
            ],
        )
    });

    // Slow run exceeds 50ms: partial mutations (`dirty = true`, `"pre"`) roll back to snapshot.
    let t0 = tokio::time::Instant::now();
    let initial_slow = Mission {
        dirty: false,
        steps: vec!["init"],
        winner: "slow",
    };
    let timed_out = tick_async_once(&mut tree, initial_slow.clone())
        .await
        .unwrap();
    assert_eq!(timed_out, Tick::fail(initial_slow));
    assert_eq!(t0.elapsed(), Duration::from_millis(50));

    // Fast run finishes in 10ms: mutations are preserved.
    let initial_fast = Mission {
        dirty: false,
        steps: vec!["init"],
        winner: "fast",
    };
    let fast_out = tick_async_once(&mut tree, initial_fast).await.unwrap();
    assert_eq!(
        fast_out,
        Tick::ok(Mission {
            dirty: true,
            steps: vec!["init", "pre", "post"],
            winner: "fast",
        })
    );
    assert_eq!(t0.elapsed(), Duration::from_millis(60));

    // Fallible error inside timeout propagates cleanly without waiting for deadline.
    let err_in = Mission {
        dirty: false,
        steps: vec!["init"],
        winner: "err",
    };
    let err = tick_async_once(&mut tree, err_in).await.unwrap_err();
    assert_eq!(err, "boom");
    assert_eq!(t0.elapsed(), Duration::from_millis(60));
}

#[tokio::test]
async fn run_channel_preempts_retry_until_success_under_10ms() {
    let retry_bt = bt!(u32 {
        ["retry_loop"] retry_until_success(
            ["long_wait"] delay_async(
                Duration::from_secs(10),
                action(|n| {
                    *n += 1;
                    BtStatus::Failure
                }),
            ),
        )
    });

    let pipeline = xform!(u32 {
        ["pass"] map(|x| x) =>
        ["bt"] pipe_async(retry_bt) =>
    });

    let (in_tx, in_rx) = mpsc::channel(4);
    let (out_tx, _out_rx) = mpsc::channel(4);
    let cancel = CancellationToken::new();

    let driver = tokio::spawn(pipeline.run_channel(in_rx, out_tx, cancel.clone()));

    in_tx.send(1).await.unwrap();
    tokio::time::sleep(Duration::from_millis(5)).await;

    let cancel_start = std::time::Instant::now();
    cancel.cancel();
    let reason = driver.await.unwrap();
    let elapsed = cancel_start.elapsed();

    assert_eq!(reason, StopReason::Cancelled);
    assert!(
        elapsed < Duration::from_millis(10),
        "expected cancellation in < 10ms, took {elapsed:?}"
    );
}
