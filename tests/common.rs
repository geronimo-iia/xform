#![allow(dead_code)]

use core::time::Duration;
use std::cell::Cell;
use std::rc::Rc;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

use xform::reactive::{Reaction, ReactiveStep};
use xform::{Clock, Node, Outcome, Reducer, Step};

pub struct VecSink<T>(std::marker::PhantomData<T>);

impl<T> VecSink<T> {
    pub fn new() -> Self {
        VecSink(std::marker::PhantomData)
    }
}

impl<T> Default for VecSink<T> {
    fn default() -> Self {
        Self::new()
    }
}

impl<T> Reducer<T> for VecSink<T> {
    type Result = Vec<T>;
    fn init(&self) -> Vec<T> {
        vec![]
    }
    fn step(&mut self, mut acc: Vec<T>, input: T) -> Step<Vec<T>> {
        acc.push(input);
        Step::Continue(acc)
    }
    fn complete(&mut self, acc: Vec<T>) -> Vec<T> {
        acc
    }
}

pub struct AlwaysFail;
impl Node<i32> for AlwaysFail {
    type State = i32;
    fn init(&self) -> i32 {
        0
    }
    fn step(&mut self, state: i32, _input: i32) -> Outcome<i32> {
        Outcome::Failure(state)
    }
}

pub struct AddToState(pub i32);
impl Node<i32> for AddToState {
    type State = i32;
    fn init(&self) -> i32 {
        0
    }
    fn step(&mut self, state: i32, _input: i32) -> Outcome<i32> {
        Outcome::Success(state + self.0)
    }
}

pub struct AlwaysSucceedNode;
impl Node<i32> for AlwaysSucceedNode {
    type State = ();
    fn init(&self) {}
    fn step(&mut self, s: (), _: i32) -> Outcome<()> {
        Outcome::Success(s)
    }
}

pub struct AlwaysFailNode;
impl Node<i32> for AlwaysFailNode {
    type State = ();
    fn init(&self) {}
    fn step(&mut self, s: (), _: i32) -> Outcome<()> {
        Outcome::Failure(s)
    }
}

pub struct ImmediateSuccessCounter;
impl Node<i32> for ImmediateSuccessCounter {
    type State = u32;
    fn init(&self) -> u32 {
        0
    }
    fn step(&mut self, s: u32, _: i32) -> Outcome<u32> {
        Outcome::Success(s + 1)
    }
}

pub struct InterruptOnSecondTick {
    pub ticked: bool,
}

impl Node<i32> for InterruptOnSecondTick {
    type State = ();
    fn init(&self) {}
    fn step(&mut self, s: (), _: i32) -> Outcome<()> {
        if self.ticked {
            Outcome::Interrupted(s)
        } else {
            self.ticked = true;
            Outcome::Running(s)
        }
    }
}

pub struct CollectReactive;

impl ReactiveStep<i32, String> for CollectReactive {
    type State = Vec<i32>;
    fn init(&self) -> Vec<i32> {
        vec![]
    }
    fn step(&mut self, mut acc: Vec<i32>, input: i32) -> Reaction<Vec<i32>, String> {
        acc.push(input);
        Reaction::Continue(acc)
    }
    fn complete(&mut self, acc: Vec<i32>) -> Vec<i32> {
        acc
    }
    fn on_error(&mut self, acc: Vec<i32>, _err: String) -> Vec<i32> {
        acc
    }
}

#[derive(Clone)]
pub struct SumReducer;
impl Reducer<i32> for SumReducer {
    type Result = i32;
    fn init(&self) -> i32 {
        0
    }
    fn step(&mut self, acc: i32, x: i32) -> Step<i32> {
        Step::Continue(acc + x)
    }
    fn complete(&mut self, acc: i32) -> i32 {
        acc
    }
}

/// Test helper tracking ticks, interrupts, and resets on a multi-tick task.
pub struct TrackedTask {
    pub ticks_needed: usize,
    pub elapsed: usize,
    pub fail_on_complete: bool,
    pub interrupts: Rc<Cell<usize>>,
    pub resets: Rc<Cell<usize>>,
    pub ticks: Rc<Cell<usize>>,
}

impl TrackedTask {
    pub fn new(
        ticks_needed: usize,
        interrupts: Rc<Cell<usize>>,
        resets: Rc<Cell<usize>>,
        ticks: Rc<Cell<usize>>,
    ) -> Self {
        Self {
            ticks_needed,
            elapsed: 0,
            fail_on_complete: false,
            interrupts,
            resets,
            ticks,
        }
    }
}

impl Node<i32> for TrackedTask {
    type State = i32;

    fn init(&self) -> i32 {
        0
    }

    fn step(&mut self, state: i32, input: i32) -> Outcome<i32> {
        self.ticks.set(self.ticks.get() + 1);
        self.elapsed += 1;
        if self.elapsed < self.ticks_needed {
            Outcome::Running(state + input)
        } else {
            self.elapsed = 0;
            if self.fail_on_complete {
                Outcome::Failure(state + input)
            } else {
                Outcome::Success(state + input)
            }
        }
    }

    fn reset(&mut self) {
        self.elapsed = 0;
        self.resets.set(self.resets.get() + 1);
    }

    fn interrupt(&mut self) {
        self.interrupts.set(self.interrupts.get() + 1);
    }
}

pub struct InterruptOnce {
    pub done: bool,
}

impl Node<i32> for InterruptOnce {
    type State = i32;

    fn init(&self) -> i32 {
        0
    }

    fn step(&mut self, state: i32, _input: i32) -> Outcome<i32> {
        if self.done {
            Outcome::Interrupted(state)
        } else {
            self.done = true;
            Outcome::Running(state)
        }
    }

    fn reset(&mut self) {
        self.done = false;
    }
}

#[derive(Clone)]
pub struct MockClock {
    now_ms: Arc<AtomicU64>,
}

impl MockClock {
    pub fn new(start_ms: u64) -> Self {
        Self {
            now_ms: Arc::new(AtomicU64::new(start_ms)),
        }
    }

    pub fn advance_ms(&self, delta: u64) {
        self.now_ms.fetch_add(delta, Ordering::SeqCst);
    }
}

impl Clock for MockClock {
    type Instant = u64;

    fn now(&self) -> u64 {
        self.now_ms.load(Ordering::SeqCst)
    }

    fn elapsed(&self, since: u64) -> Duration {
        let now = self.now_ms.load(Ordering::SeqCst);
        Duration::from_millis(now.saturating_sub(since))
    }
}

#[derive(Clone, Copy)]
pub struct ZeroClock;

impl Clock for ZeroClock {
    type Instant = u64;
    fn now(&self) -> u64 {
        0
    }
    fn elapsed(&self, _since: u64) -> Duration {
        Duration::ZERO
    }
}
