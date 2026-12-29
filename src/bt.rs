//! Compile-time fused Behavior Tree transducers (`bt!` and `define_btree!`).
//!
//! Every tree compiled by [`bt!`](crate::bt!) or [`define_btree!`](crate::define_btree) lowers
//! directly into a single flat [`Fused`](crate::__private::Fused) state machine implementing
//! [`SyncTransducer`](crate::SyncTransducer) (for sync trees),
//! [`AsyncTransducer`](crate::AsyncTransducer), and [`Describe`](crate::Describe). Trees run
//! standalone across all four execution quadrants or splice into any [`xform!`](crate::xform)
//! pipeline via `pipe(...)` / `pipe_async(...)`.

mod builder;
mod codegen;
mod define;
mod describe;
#[cfg(feature = "bt-dsl")]
pub mod dsl;
mod frontend;
mod nodes;
#[cfg(feature = "tokio")]
mod tokio_ops;
mod types;

#[doc(hidden)]
pub use builder::{BtBuilder, BtKeyDispatch, make_bt_async, make_bt_sync};
#[cfg(feature = "tokio")]
#[doc(hidden)]
pub use tokio_ops::{
    BtParallelJoin, BtParallelJoinDispatch, bt_race_2, bt_sleep, bt_tick_async, bt_timeout,
};
pub use types::{BtStatus, Tick};

/// Compiles an inline Behavior Tree over a typed blackboard `B` into a flat transducer
/// outputting [`Tick<B>`](crate::bt::Tick).
///
/// Trees containing only synchronous nodes automatically implement **both**
/// [`SyncTransducer<B, Out = Tick<B>>`](crate::SyncTransducer) and
/// [`AsyncTransducer<B, Out = Tick<B>>`](crate::AsyncTransducer). Trees containing async leaves
/// (`action_async`, `try_action_async`, `sub_async`) or Tokio timing/concurrency nodes
/// (`delay_async`, `timeout`, `parallel_race`, `parallel_join`) implement
/// [`AsyncTransducer<B, Out = Tick<B>>`](crate::AsyncTransducer). Every compiled tree also
/// implements [`Describe`](crate::Describe).
///
/// # Examples
///
/// ```
/// use xform::bt::{BtStatus, Tick};
/// use xform::{SyncTransducer, bt};
///
/// #[derive(Debug, PartialEq, Eq)]
/// struct Drone { battery: u8, launched: bool }
///
/// let mission = bt!(Drone {
///     ["root"] sequence [
///         ["battery"] condition(|d| d.battery > 20),
///         ["launch"]  action(|d| { d.launched = true; BtStatus::Success }),
///     ]
/// });
///
/// let out = mission
///     .collect_sync([Drone { battery: 80, launched: false }])
///     .unwrap();
/// assert_eq!(out, vec![Tick::ok(Drone { battery: 80, launched: true })]);
/// ```
#[macro_export]
macro_rules! bt {
    ($bb_ty:ty, $err_ty:ty { $($body:tt)* }) => {
        $crate::__bt_internal!(@entry ($bb_ty), ($err_ty), $($body)*)
    };
    ($bb_ty:ty { $($body:tt)* }) => {
        $crate::__bt_internal!(@entry ($bb_ty), (::core::convert::Infallible), $($body)*)
    };
}

/// Internal `__Bt` struct, trait implementation shells, and `BtBuilder` binder.
#[doc(hidden)]
#[macro_export]
macro_rules! __bt_internal {
    (@entry ($bb_ty:ty), ($err_ty:ty), $($body:tt)*) => {
        $crate::__bt_frontend!(@entry bt_expr (($bb_ty), ($err_ty)) sync_and_async $($body)*)
    };
    (@entry_async ($bb_ty:ty), ($err_ty:ty), $($body:tt)*) => {
        $crate::__bt_frontend!(@entry bt_expr (($bb_ty), ($err_ty)) async_only $($body)*)
    };

    (@build ($acc:expr)) => { $acc };
    (@build ($acc:expr) ($op:ident ($($args:tt)*)) $($rest:tt)*) => {
        $crate::__bt_internal!(@build ($acc.$op($($args)*)) $($rest)*)
    };

    (
        @emit sync_and_async ($bb_ty:ty) ($err_ty:ty)
        [$($params:ident)*] [$($sbounds:tt)*] [$($abounds:tt)*]
        [$($ops_acc:ty),*] [$($st_acc:ty),*]
        [$($build:tt)*]
        $root_ir:tt
    ) => {{
        #[derive(::core::fmt::Debug, ::core::clone::Clone, ::core::marker::Copy)]
        struct __Bt<__Bb, __Err, __Ops, __State>(
            $crate::__private::Fused<__Ops, __State>,
            ::core::marker::PhantomData<fn(__Bb) -> __Err>,
        );

        impl<__Bb, __Err, __Ops, __State> __Bt<__Bb, __Err, __Ops, __State> {
            #[inline(always)]
            const fn new(fused: $crate::__private::Fused<__Ops, __State>) -> Self {
                Self(fused, ::core::marker::PhantomData)
            }
        }

        $crate::__bt_internal!(
            @emit_sync_impl [$($params)*] [$($sbounds)*] [$($ops_acc),*] [$($st_acc),*] $root_ir
        );
        $crate::__bt_internal!(
            @emit_async_impl [$($params)*] [$($abounds)*] [$($ops_acc),*] [$($st_acc),*] $root_ir
        );
        $crate::__bt_internal!(
            @emit_describe_impl (false) [$($params)*] [$($sbounds)*] [$($ops_acc),*] [$($st_acc),*] $root_ir
        );

        let __builder = $crate::__bt_internal!(
            @build ($crate::__private::BtBuilder::<$bb_ty, $err_ty, (), ()>::new())
            $($build)*
        );
        $crate::__private::make_bt_sync::<$bb_ty, $err_ty, _, _, _>(__builder, __Bt::new)
    }};

    (
        @emit async_only ($bb_ty:ty) ($err_ty:ty)
        [$($params:ident)*] [$($sbounds:tt)*] [$($abounds:tt)*]
        [$($ops_acc:ty),*] [$($st_acc:ty),*]
        [$($build:tt)*]
        $root_ir:tt
    ) => {{
        #[derive(::core::fmt::Debug, ::core::clone::Clone, ::core::marker::Copy)]
        struct __Bt<__Bb, __Err, __Ops, __State>(
            $crate::__private::Fused<__Ops, __State>,
            ::core::marker::PhantomData<fn(__Bb) -> __Err>,
        );

        impl<__Bb, __Err, __Ops, __State> __Bt<__Bb, __Err, __Ops, __State> {
            #[inline(always)]
            const fn new(fused: $crate::__private::Fused<__Ops, __State>) -> Self {
                Self(fused, ::core::marker::PhantomData)
            }
        }

        $crate::__bt_internal!(
            @emit_async_impl [$($params)*] [$($abounds)*] [$($ops_acc),*] [$($st_acc),*] $root_ir
        );
        $crate::__bt_internal!(
            @emit_describe_impl (true) [$($params)*] [$($abounds)*] [$($ops_acc),*] [$($st_acc),*] $root_ir
        );

        let __builder = $crate::__bt_internal!(
            @build ($crate::__private::BtBuilder::<$bb_ty, $err_ty, (), ()>::new())
            $($build)*
        );
        $crate::__private::make_bt_async::<$bb_ty, $err_ty, _, _, _>(__builder, __Bt::new)
    }};

    // =========================================================================
    // `SyncTransducer` IMPLEMENTATION SHELL
    // =========================================================================
    (
        @emit_sync_impl [$($params:ident)*] [$($sbounds:tt)*]
        [$($ops_acc:ty),*] [$($st_acc:ty),*] $root_ir:tt
    ) => {
        #[allow(clippy::all, clippy::pedantic, unused_mut)]
        impl<__Bb, __Err $(, $params)*> __Bt<
            __Bb,
            __Err,
            $crate::__xform_nested_ty!($($ops_acc),*),
            $crate::__xform_nested_ty!($($st_acc),*),
        >
        where
            $($sbounds)*
        {
            #[inline]
            fn __tick_sync(
                &mut self,
                mut __bb: __Bb,
            ) -> ::core::result::Result<$crate::bt::Tick<__Bb>, __Err> {
                let __status = $crate::__bt_codegen!(@eval sync self __bb $root_ir);
                ::core::result::Result::Ok($crate::bt::Tick::new(__bb, __status))
            }
        }

        #[allow(clippy::all, clippy::pedantic, unused_mut)]
        impl<__Bb, __Err $(, $params)*> $crate::SyncTransducer<__Bb>
            for __Bt<
                __Bb,
                __Err,
                $crate::__xform_nested_ty!($($ops_acc),*),
                $crate::__xform_nested_ty!($($st_acc),*),
            >
        where
            $($sbounds)*
        {
            type Out = $crate::bt::Tick<__Bb>;
            type Err = __Err;

            #[inline]
            fn push_sync<__SinkF>(
                &mut self,
                __val: __Bb,
                mut __on_item: __SinkF,
            ) -> ::core::result::Result<$crate::StepFlow, Self::Err>
            where
                __SinkF: ::core::ops::FnMut(Self::Out) -> ::core::result::Result<::core::ops::ControlFlow<()>, Self::Err>,
            {
                let __tick = self.__tick_sync(__val)?;
                match (__on_item)(__tick)? {
                    ::core::ops::ControlFlow::Continue(()) => {
                        ::core::result::Result::Ok($crate::StepFlow::Continue)
                    }
                    ::core::ops::ControlFlow::Break(()) => {
                        ::core::result::Result::Ok($crate::StepFlow::SinkClosed)
                    }
                }
            }

            #[inline]
            fn flush_sync<__SinkF>(
                &mut self,
                _on_item: __SinkF,
            ) -> ::core::result::Result<$crate::StepFlow, Self::Err>
            where
                __SinkF: ::core::ops::FnMut(Self::Out) -> ::core::result::Result<::core::ops::ControlFlow<()>, Self::Err>,
            {
                ::core::result::Result::Ok($crate::StepFlow::Continue)
            }

            #[inline]
            fn into_iter_sync<__UpI>(
                self,
                upstream: __UpI,
            ) -> impl ::core::iter::Iterator<Item = ::core::result::Result<Self::Out, Self::Err>>
            where
                __UpI: ::core::iter::IntoIterator<Item = __Bb>,
            {
                $crate::SyncTransducer::__into_try_iter_sync(
                    self,
                    ::core::iter::Iterator::map(
                        ::core::iter::IntoIterator::into_iter(upstream),
                        ::core::result::Result::Ok,
                    ),
                )
            }

            #[doc(hidden)]
            #[inline]
            fn __into_try_iter_sync<__UpI>(
                mut self,
                upstream: __UpI,
            ) -> impl ::core::iter::Iterator<Item = ::core::result::Result<Self::Out, Self::Err>>
            where
                __UpI: ::core::iter::IntoIterator<Item = ::core::result::Result<__Bb, Self::Err>>,
            {
                let mut __upstream = ::core::iter::IntoIterator::into_iter(upstream);
                let mut __done = false;
                ::core::iter::from_fn(move || {
                    if __done {
                        return ::core::option::Option::None;
                    }
                    match ::core::iter::Iterator::next(&mut __upstream)? {
                        ::core::result::Result::Ok(__bb) => match self.__tick_sync(__bb) {
                            ::core::result::Result::Ok(__tick) => {
                                ::core::option::Option::Some(::core::result::Result::Ok(__tick))
                            }
                            ::core::result::Result::Err(__err) => {
                                __done = true;
                                ::core::option::Option::Some(::core::result::Result::Err(__err))
                            }
                        },
                        ::core::result::Result::Err(__err) => {
                            __done = true;
                            ::core::option::Option::Some(::core::result::Result::Err(__err))
                        }
                    }
                })
            }
        }
    };

    // =========================================================================
    // `AsyncTransducer` IMPLEMENTATION SHELL
    // =========================================================================
    (
        @emit_async_impl [$($params:ident)*] [$($abounds:tt)*]
        [$($ops_acc:ty),*] [$($st_acc:ty),*] $root_ir:tt
    ) => {
        #[allow(clippy::all, clippy::pedantic, unused_mut)]
        impl<__Bb, __Err $(, $params)*> __Bt<
            __Bb,
            __Err,
            $crate::__xform_nested_ty!($($ops_acc),*),
            $crate::__xform_nested_ty!($($st_acc),*),
        >
        where
            $($abounds)*
        {
            #[inline]
            fn __tick_async(
                &mut self,
                mut __bb: __Bb,
            ) -> impl ::core::future::Future<Output = ::core::result::Result<$crate::bt::Tick<__Bb>, __Err>>
                + ::core::marker::Send
            {
                async move {
                    let __status = $crate::__bt_codegen!(@eval async self __bb $root_ir);
                    ::core::result::Result::Ok($crate::bt::Tick::new(__bb, __status))
                }
            }
        }

        #[allow(clippy::all, clippy::pedantic, unused_mut)]
        impl<__Bb, __Err $(, $params)*> $crate::AsyncTransducer<__Bb>
            for __Bt<
                __Bb,
                __Err,
                $crate::__xform_nested_ty!($($ops_acc),*),
                $crate::__xform_nested_ty!($($st_acc),*),
            >
        where
            $($abounds)*
        {
            type Out = $crate::bt::Tick<__Bb>;
            type Err = __Err;

            #[inline]
            fn push_async<__SinkF, __SinkFut>(
                &mut self,
                __val: __Bb,
                mut __on_item: __SinkF,
            ) -> impl ::core::future::Future<Output = ::core::result::Result<$crate::StepFlow, Self::Err>>
                + ::core::marker::Send
            where
                __SinkF: ::core::ops::FnMut(Self::Out) -> __SinkFut + ::core::marker::Send,
                __SinkFut: ::core::future::Future<
                        Output = ::core::result::Result<::core::ops::ControlFlow<()>, Self::Err>,
                    > + ::core::marker::Send,
            {
                async move {
                    let __tick = self.__tick_async(__val).await?;
                    let __flow = {
                        let __fut = (__on_item)(__tick);
                        __fut
                    }
                    .await?;
                    match __flow {
                        ::core::ops::ControlFlow::Continue(()) => {
                            ::core::result::Result::Ok($crate::StepFlow::Continue)
                        }
                        ::core::ops::ControlFlow::Break(()) => {
                            ::core::result::Result::Ok($crate::StepFlow::SinkClosed)
                        }
                    }
                }
            }

            #[inline]
            fn flush_async<__SinkF, __SinkFut>(
                &mut self,
                _on_item: __SinkF,
            ) -> impl ::core::future::Future<Output = ::core::result::Result<$crate::StepFlow, Self::Err>>
                + ::core::marker::Send
            where
                __SinkF: ::core::ops::FnMut(Self::Out) -> __SinkFut + ::core::marker::Send,
                __SinkFut: ::core::future::Future<
                        Output = ::core::result::Result<::core::ops::ControlFlow<()>, Self::Err>,
                    > + ::core::marker::Send,
            {
                async { ::core::result::Result::Ok($crate::StepFlow::Continue) }
            }

            #[doc(hidden)]
            #[inline]
            fn __push_sink_async<__Sink>(
                &mut self,
                __val: __Bb,
                __sink: &mut __Sink,
            ) -> impl ::core::future::Future<Output = ::core::result::Result<$crate::StepFlow, Self::Err>>
                + ::core::marker::Send
            where
                __Bb: ::core::marker::Send,
                __Sink: $crate::__private::AsyncSink<Self::Out, Err = Self::Err>,
            {
                async move {
                    let __tick = self.__tick_async(__val).await?;
                    match $crate::__private::AsyncSink::emit(__sink, __tick).await? {
                        ::core::ops::ControlFlow::Continue(()) => {
                            ::core::result::Result::Ok($crate::StepFlow::Continue)
                        }
                        ::core::ops::ControlFlow::Break(()) => {
                            ::core::result::Result::Ok($crate::StepFlow::SinkClosed)
                        }
                    }
                }
            }

            #[doc(hidden)]
            #[inline]
            fn __flush_sink_async<__Sink>(
                &mut self,
                _sink: &mut __Sink,
            ) -> impl ::core::future::Future<Output = ::core::result::Result<$crate::StepFlow, Self::Err>>
                + ::core::marker::Send
            where
                __Sink: $crate::__private::AsyncSink<Self::Out, Err = Self::Err>,
            {
                async { ::core::result::Result::Ok($crate::StepFlow::Continue) }
            }
        }
    };

    // =========================================================================
    // `Describe` IMPLEMENTATION SHELL
    // =========================================================================
    (
        @emit_describe_impl ($is_async:expr) [$($params:ident)*] [$($bounds:tt)*]
        [$($ops_acc:ty),*] [$($st_acc:ty),*] $root_ir:tt
    ) => {
        #[allow(clippy::all, clippy::pedantic, unused_mut)]
        impl<__Bb, __Err $(, $params)*> $crate::Describe
            for __Bt<
                __Bb,
                __Err,
                $crate::__xform_nested_ty!($($ops_acc),*),
                $crate::__xform_nested_ty!($($st_acc),*),
            >
        where
            $($bounds)*
        {
            fn describe(&self) -> $crate::PipelineDescriptor {
                let mut __stages = $crate::__private::Vec::with_capacity(1);
                __stages.push($crate::__bt_describe!(@node self $root_ir));
                $crate::PipelineDescriptor {
                    name: ::core::option::Option::None,
                    input_type: $crate::__private::Cow::Borrowed(::core::any::type_name::<__Bb>()),
                    output_type: $crate::__private::Cow::Borrowed(
                        ::core::any::type_name::<$crate::bt::Tick<__Bb>>(),
                    ),
                    error_type: $crate::__private::Cow::Borrowed(::core::any::type_name::<__Err>()),
                    is_async: $is_async,
                    stages: __stages,
                }
            }
        }
    };
}
