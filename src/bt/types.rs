//! Core Behavior Tree tick status and blackboard carrier types.

/// Outcome status of ticking a Behavior Tree node.
#[must_use]
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub enum BtStatus {
    /// The node succeeded.
    Success,
    /// The node failed.
    Failure,
    /// The node is still in progress and expects a subsequent tick.
    Running,
}

impl BtStatus {
    /// Returns `true` when `self` is [`BtStatus::Success`].
    #[inline]
    #[must_use]
    pub const fn is_success(self) -> bool {
        matches!(self, Self::Success)
    }

    /// Returns `true` when `self` is [`BtStatus::Failure`].
    #[inline]
    #[must_use]
    pub const fn is_failure(self) -> bool {
        matches!(self, Self::Failure)
    }

    /// Returns `true` when `self` is [`BtStatus::Running`].
    #[inline]
    #[must_use]
    pub const fn is_running(self) -> bool {
        matches!(self, Self::Running)
    }

    /// Flips [`BtStatus::Success`] and [`BtStatus::Failure`], preserving [`BtStatus::Running`].
    #[inline]
    pub const fn invert(self) -> Self {
        match self {
            Self::Success => Self::Failure,
            Self::Failure => Self::Success,
            Self::Running => Self::Running,
        }
    }
}

/// Output carrier pairing an owned blackboard `B` with its final [`BtStatus`].
#[must_use]
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub struct Tick<B> {
    /// Owned blackboard context after ticking the tree.
    pub ctx: B,
    /// Outcome status produced by the root node.
    pub status: BtStatus,
}

impl<B> Tick<B> {
    /// Constructs a [`Tick`] with the given blackboard and status.
    #[inline]
    pub const fn new(ctx: B, status: BtStatus) -> Self {
        Self { ctx, status }
    }

    /// Constructs a [`Tick`] with [`BtStatus::Success`].
    #[inline]
    pub const fn ok(ctx: B) -> Self {
        Self::new(ctx, BtStatus::Success)
    }

    /// Constructs a [`Tick`] with [`BtStatus::Failure`].
    #[inline]
    pub const fn fail(ctx: B) -> Self {
        Self::new(ctx, BtStatus::Failure)
    }

    /// Constructs a [`Tick`] with [`BtStatus::Running`].
    #[inline]
    pub const fn running(ctx: B) -> Self {
        Self::new(ctx, BtStatus::Running)
    }

    /// Returns `true` when `self.status` is [`BtStatus::Success`].
    #[inline]
    #[must_use]
    pub const fn is_success(&self) -> bool {
        self.status.is_success()
    }

    /// Returns `true` when `self.status` is [`BtStatus::Failure`].
    #[inline]
    #[must_use]
    pub const fn is_failure(&self) -> bool {
        self.status.is_failure()
    }

    /// Returns `true` when `self.status` is [`BtStatus::Running`].
    #[inline]
    #[must_use]
    pub const fn is_running(&self) -> bool {
        self.status.is_running()
    }

    /// Consumes `self`, returning `(self.ctx, self.status)`.
    #[inline]
    pub fn into_parts(self) -> (B, BtStatus) {
        (self.ctx, self.status)
    }
}

impl<B> From<(B, BtStatus)> for Tick<B> {
    #[inline]
    fn from((ctx, status): (B, BtStatus)) -> Self {
        Self { ctx, status }
    }
}
