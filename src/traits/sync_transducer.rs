//! Synchronous monadic transducer trait.

use alloc::collections::VecDeque;
use alloc::vec::Vec;
use core::ops::ControlFlow;

use crate::compose::Then;

use super::StepFlow;

/// Synchronous monadic transducer transforming `In` items into `0..N` `Self::Out` items
/// with short-circuiting [`StepFlow`] and fallible `Self::Err` propagation.
///
/// Pipelines built with [`xform!`](crate::xform) or [`define_transducer!`](crate::define_transducer)
/// that contain no async-only operators automatically implement both `SyncTransducer` and
/// [`AsyncTransducer`](super::AsyncTransducer).
///
/// # Example
///
/// ```
/// use core::ops::ControlFlow;
/// use xform::{StepFlow, SyncTransducer, xform};
///
/// let mut pipe = xform!(u32 {
///     filter(|x| *x % 2 == 0) =>
///     chunk(2) =>
/// });
///
/// let mut out = Vec::new();
/// for item in [1, 2, 3, 4, 5, 6] {
///     let flow = pipe
///         .push_sync(item, |batch| {
///             out.push(batch);
///             Ok(ControlFlow::Continue(()))
///         })
///         .unwrap();
///     assert_eq!(flow, StepFlow::Continue);
/// }
/// let _ = pipe
///     .flush_sync(|batch| {
///         out.push(batch);
///         Ok(ControlFlow::Continue(()))
///     })
///     .unwrap();
/// assert_eq!(out, vec![vec![2, 4], vec![6]]);
/// ```
pub trait SyncTransducer<In>: Sized {
    /// Output item type emitted downstream.
    type Out;
    /// Error type produced by fallible stages or the downstream sink.
    type Err;

    /// Pushes a single input item through the fused pipeline.
    ///
    /// # Errors
    ///
    /// Returns `Err(Self::Err)` if any fallible stage or `on_item` returns an error.
    fn push_sync<F>(&mut self, val: In, on_item: F) -> Result<StepFlow, Self::Err>
    where
        F: FnMut(Self::Out) -> Result<ControlFlow<()>, Self::Err>;

    /// Flushes any buffered state when upstream closes cleanly or a stage returns
    /// [`StepFlow::SourceDone`].
    ///
    /// # Errors
    ///
    /// Returns `Err(Self::Err)` if any flushing stage or `on_item` returns an error.
    fn flush_sync<F>(&mut self, on_item: F) -> Result<StepFlow, Self::Err>
    where
        F: FnMut(Self::Out) -> Result<ControlFlow<()>, Self::Err>;

    /// Internal-iteration pull driver that drains `upstream` and flushes cleanly on completion.
    ///
    /// # Errors
    ///
    /// Returns `Err(Self::Err)` immediately if any stage or `on_item` fails.
    fn drive_sync<I, F>(&mut self, upstream: I, mut on_item: F) -> Result<(), Self::Err>
    where
        I: IntoIterator<Item = In>,
        F: FnMut(Self::Out) -> Result<ControlFlow<()>, Self::Err>,
    {
        for item in upstream {
            match self.push_sync(item, &mut on_item)? {
                StepFlow::Continue => {}
                StepFlow::SourceDone => {
                    let _ = self.flush_sync(&mut on_item)?;
                    return Ok(());
                }
                StepFlow::SinkClosed => return Ok(()),
            }
        }
        let _ = self.flush_sync(&mut on_item)?;
        Ok(())
    }

    /// External-iteration pull driver returning a zero-box [`Iterator`].
    fn into_iter_sync<I>(self, upstream: I) -> impl Iterator<Item = Result<Self::Out, Self::Err>>
    where
        I: IntoIterator<Item = In>;

    /// Drains `upstream` and flushes remaining state into a [`Vec<Self::Out>`].
    ///
    /// # Errors
    ///
    /// Returns `Err(Self::Err)` immediately if any stage fails.
    fn collect_sync<I>(mut self, upstream: I) -> Result<Vec<Self::Out>, Self::Err>
    where
        I: IntoIterator<Item = In>,
    {
        let mut out = Vec::new();
        self.drive_sync(upstream, |item| {
            out.push(item);
            Ok(ControlFlow::Continue(()))
        })?;
        Ok(out)
    }

    /// Composes `self` followed by `next` into a unified [`Then<Self, Next>`] transducer.
    #[inline]
    fn then<Next>(self, next: Next) -> Then<Self, Next>
    where
        Next: SyncTransducer<Self::Out, Err = Self::Err>,
    {
        Then::new(self, next)
    }

    /// Internal fallible-upstream pull adapter used by [`Then::into_iter_sync`] for zero-box
    /// lazy composition. Overridden with a zero-allocation state machine by all macro-generated
    /// pipelines.
    #[doc(hidden)]
    fn __into_try_iter_sync<I>(
        mut self,
        upstream: I,
    ) -> impl Iterator<Item = Result<Self::Out, Self::Err>>
    where
        I: IntoIterator<Item = Result<In, Self::Err>>,
    {
        let mut up = upstream.into_iter();
        let mut buf: VecDeque<Result<Self::Out, Self::Err>> = VecDeque::new();
        let mut source_done = false;
        let mut flushed = false;
        let mut done = false;

        core::iter::from_fn(move || {
            loop {
                if let Some(res) = buf.pop_front() {
                    if res.is_err() {
                        done = true;
                    }
                    return Some(res);
                }
                if done {
                    return None;
                }
                if !source_done {
                    match up.next() {
                        Some(Ok(val)) => {
                            match self.push_sync(val, |item| {
                                buf.push_back(Ok(item));
                                Ok(ControlFlow::Continue(()))
                            }) {
                                Ok(StepFlow::Continue) => {}
                                Ok(StepFlow::SourceDone) => {
                                    source_done = true;
                                }
                                Ok(StepFlow::SinkClosed) => {
                                    done = true;
                                }
                                Err(err) => {
                                    buf.push_back(Err(err));
                                }
                            }
                            continue;
                        }
                        Some(Err(err)) => {
                            done = true;
                            return Some(Err(err));
                        }
                        None => {
                            source_done = true;
                        }
                    }
                }
                if !flushed {
                    flushed = true;
                    if let Err(err) = self.flush_sync(|item| {
                        buf.push_back(Ok(item));
                        Ok(ControlFlow::Continue(()))
                    }) {
                        buf.push_back(Err(err));
                    }
                    continue;
                }
                done = true;
                return None;
            }
        })
    }
}
