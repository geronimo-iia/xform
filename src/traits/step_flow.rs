//! Step control-flow signal for pipeline execution.

use core::ops::ControlFlow;

/// Internal step control-flow signal distinguishing stage exhaustion from downstream closure.
#[must_use]
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub enum StepFlow {
    /// Ready for more upstream items.
    Continue,
    /// An internal stage (such as `take` or `take_while`) exhausted upstream;
    /// downstream buffered accumulators still flush cleanly before stopping.
    SourceDone,
    /// The terminal downstream consumer closed or returned [`ControlFlow::Break`];
    /// execution aborts immediately without flushing.
    SinkClosed,
}

impl StepFlow {
    /// Maps a user-facing sink [`ControlFlow`] into [`StepFlow`].
    #[inline]
    pub const fn from_sink(flow: ControlFlow<()>) -> Self {
        match flow {
            ControlFlow::Continue(()) => Self::Continue,
            ControlFlow::Break(()) => Self::SinkClosed,
        }
    }

    /// Converts [`StepFlow`] into a standard [`ControlFlow`].
    #[inline]
    pub const fn into_control_flow(self) -> ControlFlow<()> {
        match self {
            Self::Continue => ControlFlow::Continue(()),
            Self::SourceDone | Self::SinkClosed => ControlFlow::Break(()),
        }
    }

    /// Returns `true` when the pipeline can accept more upstream items.
    #[inline]
    #[must_use]
    pub const fn is_continue(self) -> bool {
        matches!(self, Self::Continue)
    }
}

impl From<ControlFlow<()>> for StepFlow {
    #[inline]
    fn from(flow: ControlFlow<()>) -> Self {
        Self::from_sink(flow)
    }
}

impl From<StepFlow> for ControlFlow<()> {
    #[inline]
    fn from(flow: StepFlow) -> Self {
        flow.into_control_flow()
    }
}
