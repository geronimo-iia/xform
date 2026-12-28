//! Multi-pass Stage-IR compile-time loop-fusing macro compiler (`xform!` and `define_transducer!`).

mod analyze;
mod async_impl;
mod define;
mod describe;
mod frontend;
mod ops_eval;
mod ops_meta;
mod pull;
mod push;

/// Compiles an inline monadic transducer pipeline into a flat, zero-allocation state machine.
///
/// Pipelines without `*_async` or `chunk_timeout` stages automatically implement **both**
/// [`SyncTransducer`](crate::SyncTransducer) and [`AsyncTransducer`](crate::AsyncTransducer).
/// Pipelines containing async stages (`map_async`, `and_then_async`, `filter_map_async`,
/// `try_filter_map_async`, `chunk_timeout`, `pipe_async`) implement
/// [`AsyncTransducer`](crate::AsyncTransducer). Every generated pipeline also implements
/// [`Describe`](crate::Describe).
///
/// When `$err_ty` is omitted (`xform!(InType { ... })`), the error type defaults to
/// [`core::convert::Infallible`]. Every stage optionally accepts a leading `["stage_label"]`
/// annotation used by [`Describe`](crate::Describe) and the optional `tracing` feature.
///
/// # Supported Operators
///
/// | Category | Operators |
/// |---|---|
/// | **Stateless** | `map(f)`, `filter(pred)`, `filter_map(f)`, `inspect(f)` / `tap(f)` |
/// | **Fallible** | `try_map(f)` / `and_then(f)`, `try_filter(pred)` |
/// | **Async** | `map_async(f)`, `and_then_async(f)`, `filter_map_async(f)`, `try_filter_map_async(f)` |
/// | **1-to-Many** | `flat_map(f)`, `flatten()` |
/// | **Slicing** | `take(n)`, `skip(n)`, `take_while(pred)`, `skip_while(pred)` |
/// | **Stateful** | `enumerate()`, `dedup()`, `scan(init, f)` |
/// | **Windowing** | `chunk(n)` (flushes remainder), `batch(n)` (drops remainder), `chunk_timeout(n, dur)` (`std`) |
/// | **Reducing** | `reduce(init, f)` / `fold(init, f)` (emits once on flush) |
/// | **Composition** | `pipe(sub_sync)`, `pipe_async(sub_async)` |
///
/// # Examples
///
/// ```
/// use xform::{SyncTransducer, xform};
///
/// let pipe = xform!(u32 {
///     ["expand"] flat_map(|n| [n, n * 10]) =>
///     ["even"]   filter(|x| *x % 2 == 0) =>
///     ["window"] chunk(2) =>
///     ["sum"]    map(|c| c.into_iter().sum::<u32>()) =>
/// });
///
/// let out = pipe.collect_sync([1, 2, 3]).unwrap();
/// assert_eq!(out, vec![12, 50]);
/// ```
#[macro_export]
macro_rules! xform {
    ($in_ty:ty, $err_ty:ty { $($body:tt)* }) => {
        $crate::__xform_internal!(@entry ($in_ty), ($err_ty), $($body)*)
    };
    ($in_ty:ty { $($body:tt)* }) => {
        $crate::__xform_internal!(@entry ($in_ty), (::core::convert::Infallible), $($body)*)
    };
}

/// Right-nested tuple type constructor (4-way unrolled for low recursion depth).
#[doc(hidden)]
#[macro_export]
macro_rules! __xform_nested_ty {
    () => { () };
    ($a:ty, $b:ty, $c:ty, $d:ty $(, $tail:ty)* $(,)?) => {
        ($a, ($b, ($c, ($d, $crate::__xform_nested_ty!($($tail),*)))))
    };
    ($head:ty $(, $tail:ty)* $(,)?) => {
        ($head, $crate::__xform_nested_ty!($($tail),*))
    };
}

/// Right-nested tuple slot indexer (4-way unrolled for low recursion depth).
#[doc(hidden)]
#[macro_export]
macro_rules! __xform_slot {
    ($base:expr, []) => { $base.0 };
    ($base:expr, [$a:tt $b:tt $c:tt $d:tt $($tail:tt)*]) => {
        $crate::__xform_slot!($base.1.1.1.1, [$($tail)*])
    };
    ($base:expr, [$head:tt $($tail:tt)*]) => {
        $crate::__xform_slot!($base.1, [$($tail)*])
    };
}

/// Internal compiler entry points, `__Xform` struct/trait impl shells, and builder binding.
#[doc(hidden)]
#[macro_export]
macro_rules! __xform_internal {
    // =========================================================================
    // ENTRY POINTS
    // =========================================================================
    (@entry ($in_ty:ty), ($err_ty:ty), $($body:tt)*) => {
        $crate::__xform_frontend!(@parse xform_expr (($in_ty), ($err_ty)) sync_and_async $($body)*)
    };
    (@entry_async ($in_ty:ty), ($err_ty:ty), $($body:tt)*) => {
        $crate::__xform_frontend!(@parse xform_expr (($in_ty), ($err_ty)) async_only $($body)*)
    };
    (@define_fn_entry [$($meta:tt)*] ($vis:vis) $name:ident ($($args:tt)*)
        ($in_ty:ty) ($out_ty:ty) ($err_ty:ty) auto { $($body:tt)* }
    ) => {
        $crate::__xform_frontend! {
            @parse (define_fn [$($meta)*] ($vis) $name ($($args)*) ($in_ty) ($out_ty) ($err_ty) { $($body)* })
            () sync_and_async $($body)*
        }
    };
    (@define_struct_entry [$($meta:tt)*] ($vis:vis) $name:ident ($($args:tt)*)
        ($in_ty:ty) ($out_ty:ty) ($err_ty:ty) auto { $($body:tt)* }
    ) => {
        $crate::__xform_frontend! {
            @parse (define_struct [$($meta)*] ($vis) $name ($($args)*) ($in_ty) ($out_ty) ($err_ty) { $($body)* })
            () sync_and_async $($body)*
        }
    };

    // =========================================================================
    // SEGMENT EMITTER (`__Xform` STRUCT + TRAIT IMPL SHELLS + BUILDER BINDING)
    // =========================================================================
    (
        @emit_segment sync_and_async $in_spec:tt ($out_ty:ty)
        [$($params:ident)*] [$($sbounds:tt)*] [$($abounds:tt)*]
        [$($ops_acc:ty),*] [$($st_acc:ty),*]
        [$($ir:tt)*]
    ) => {{
        #[derive(::core::fmt::Debug, ::core::clone::Clone, ::core::marker::Copy)]
        struct __Xform<__In, __Err, __Ops, __State>(
            $crate::__private::Fused<__Ops, __State>,
            ::core::marker::PhantomData<fn(__In) -> __Err>,
        );

        impl<__In, __Err, __Ops, __State> __Xform<__In, __Err, __Ops, __State> {
            #[inline(always)]
            const fn new(fused: $crate::__private::Fused<__Ops, __State>) -> Self {
                Self(fused, ::core::marker::PhantomData)
            }
        }

        $crate::__xform_internal!(
            @emit_sync_impl ($out_ty) [$($params)*] [$($sbounds)*]
            [$($ops_acc),*] [$($st_acc),*] [$($ir)*]
        );
        $crate::__xform_async_impl!(
            (__Xform) ($out_ty) [$($params)*] [$($abounds)*]
            [$($ops_acc),*] [$($st_acc),*] [$($ir)*]
        );
        $crate::__xform_describe!(
            @emit_impl (__Xform) (false) ($out_ty) [$($params)*] [$($sbounds)*]
            [$($ops_acc),*] [$($st_acc),*] [$($ir)*]
        );

        $crate::__xform_internal!(@construct_sync $in_spec [$($ir)*])
    }};

    (
        @emit_segment async_only $in_spec:tt ($out_ty:ty)
        [$($params:ident)*] [$($sbounds:tt)*] [$($abounds:tt)*]
        [$($ops_acc:ty),*] [$($st_acc:ty),*]
        [$($ir:tt)*]
    ) => {{
        #[derive(::core::fmt::Debug, ::core::clone::Clone, ::core::marker::Copy)]
        struct __Xform<__In, __Err, __Ops, __State>(
            $crate::__private::Fused<__Ops, __State>,
            ::core::marker::PhantomData<fn(__In) -> __Err>,
        );

        impl<__In, __Err, __Ops, __State> __Xform<__In, __Err, __Ops, __State> {
            #[inline(always)]
            const fn new(fused: $crate::__private::Fused<__Ops, __State>) -> Self {
                Self(fused, ::core::marker::PhantomData)
            }
        }

        $crate::__xform_async_impl!(
            (__Xform) ($out_ty) [$($params)*] [$($abounds)*]
            [$($ops_acc),*] [$($st_acc),*] [$($ir)*]
        );
        $crate::__xform_describe!(
            @emit_impl (__Xform) (true) ($out_ty) [$($params)*] [$($abounds)*]
            [$($ops_acc),*] [$($st_acc),*] [$($ir)*]
        );

        $crate::__xform_internal!(@construct_async $in_spec [$($ir)*])
    }};

    // Left-to-right method-chained witness builder (2 arms total, generic over canonical `$op`)
    (@build_chain ($acc:expr)) => { $acc };
    (
        @build_chain ($acc:expr)
        [(meta $l:tt $s:literal $dk:ident $dt:ident) (slots $od:tt $sd:tt) (kind $ek:ident $fl:ident $tm:ident) (op $op:ident ($($args:tt)*))]
        $($rest:tt)*
    ) => {
        $crate::__xform_internal!(@build_chain ($acc.$op($($args)*)) $($rest)*)
    };

    (@construct_sync (type_in ($in_ty:ty) ($err_ty:ty)) [$($ir:tt)*]) => {{
        let __builder = $crate::__xform_internal!(
            @build_chain ($crate::__private::FusedBuilder::<$in_ty, $in_ty, $err_ty, (), ()>::new())
            $($ir)*
        );
        $crate::__private::make_sync::<$in_ty, _, $err_ty, _, _, _>(__builder, __Xform::new)
    }};
    (@construct_sync (marker_in $marker:ident) [$($ir:tt)*]) => {{
        let __builder = $crate::__xform_internal!(
            @build_chain ($crate::__private::FusedBuilder::from_marker($marker))
            $($ir)*
        );
        $crate::__private::make_sync_from_marker($marker, __builder, __Xform::new)
    }};
    (@construct_async (type_in ($in_ty:ty) ($err_ty:ty)) [$($ir:tt)*]) => {{
        let __builder = $crate::__xform_internal!(
            @build_chain ($crate::__private::FusedBuilder::<$in_ty, $in_ty, $err_ty, (), ()>::new())
            $($ir)*
        );
        $crate::__private::make_async::<$in_ty, _, $err_ty, _, _, _>(__builder, __Xform::new)
    }};
    (@construct_async (marker_in $marker:ident) [$($ir:tt)*]) => {{
        let __builder = $crate::__xform_internal!(
            @build_chain ($crate::__private::FusedBuilder::from_marker($marker))
            $($ir)*
        );
        $crate::__private::make_async_from_marker($marker, __builder, __Xform::new)
    }};

    // =========================================================================
    // TRAIT IMPL SHELLS (`SyncTransducer`, `AsyncTransducer`, `Describe`)
    // =========================================================================
    (
        @emit_sync_impl ($out_ty:ty) [$($params:ident)*] [$($sbounds:tt)*]
        [$($ops_acc:ty),*] [$($st_acc:ty),*] [$($ir:tt)*]
    ) => {
        #[allow(clippy::all, clippy::pedantic, unused_mut)]
        impl<__In, __Err $(, $params)*> $crate::SyncTransducer<__In>
            for __Xform<
                __In,
                __Err,
                $crate::__xform_nested_ty!($($ops_acc),*),
                $crate::__xform_nested_ty!($($st_acc),*),
            >
        where
            $($sbounds)*
        {
            type Out = $out_ty;
            type Err = __Err;

            #[inline]
            fn push_sync<__SinkF>(
                &mut self,
                __val: __In,
                mut __on_item: __SinkF,
            ) -> ::core::result::Result<$crate::StepFlow, Self::Err>
            where
                __SinkF: ::core::ops::FnMut(Self::Out) -> ::core::result::Result<::core::ops::ControlFlow<()>, Self::Err>,
            {
                let mut __flow = $crate::StepFlow::Continue;
                '__item: {
                    $crate::__xform_push!(
                        @step self, __val, '__item, __flow, (sync_sink __on_item), $($ir)*
                    );
                }
                ::core::result::Result::Ok(__flow)
            }

            #[inline]
            fn flush_sync<__SinkF>(
                &mut self,
                mut __on_item: __SinkF,
            ) -> ::core::result::Result<$crate::StepFlow, Self::Err>
            where
                __SinkF: ::core::ops::FnMut(Self::Out) -> ::core::result::Result<::core::ops::ControlFlow<()>, Self::Err>,
            {
                let _ = &mut __on_item;
                $crate::__xform_push!(@flush self, (sync_sink __on_item), $($ir)*);
                ::core::result::Result::Ok($crate::StepFlow::Continue)
            }

            #[inline]
            fn into_iter_sync<__UpI>(
                self,
                upstream: __UpI,
            ) -> impl ::core::iter::Iterator<Item = ::core::result::Result<Self::Out, Self::Err>>
            where
                __UpI: ::core::iter::IntoIterator<Item = __In>,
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
                __UpI: ::core::iter::IntoIterator<Item = ::core::result::Result<__In, Self::Err>>,
            {
                let mut __upstream = ::core::iter::IntoIterator::into_iter(upstream);
                let mut __source_done = false;
                let mut __done = false;

                ::core::iter::from_fn(move || {
                    if __done {
                        return ::core::option::Option::None;
                    }
                    loop {
                        let mut __cut_resume = false;
                        let __resumed = $crate::__xform_pull!(
                            @resume self, __done, __cut_resume, $($ir)*
                        );
                        if __cut_resume {
                            __source_done = true;
                        }
                        if let ::core::option::Option::Some(__res) = __resumed {
                            return ::core::option::Option::Some(__res);
                        }
                        if __done {
                            return ::core::option::Option::None;
                        }

                        if !__source_done {
                            match ::core::iter::Iterator::next(&mut __upstream) {
                                ::core::option::Option::Some(::core::result::Result::Ok(__val)) => {
                                    let mut __cut_step = false;
                                    let __stepped = $crate::__xform_pull!(
                                        @step self, __val, __done, __cut_step, $($ir)*
                                    );
                                    if __cut_step {
                                        __source_done = true;
                                    }
                                    if let ::core::option::Option::Some(__res) = __stepped {
                                        return ::core::option::Option::Some(__res);
                                    }
                                    if __done {
                                        return ::core::option::Option::None;
                                    }
                                    continue;
                                }
                                ::core::option::Option::Some(::core::result::Result::Err(__err)) => {
                                    __done = true;
                                    return ::core::option::Option::Some(::core::result::Result::Err(__err));
                                }
                                ::core::option::Option::None => {
                                    __source_done = true;
                                }
                            }
                        }

                        let mut __progressed = false;
                        let mut __cut_flush = false;
                        let __flushed = $crate::__xform_pull!(
                            @flush self, __done, __cut_flush, __progressed, $($ir)*
                        );
                        let _ = __cut_flush;
                        if let ::core::option::Option::Some(__res) = __flushed {
                            return ::core::option::Option::Some(__res);
                        }
                        if __done || !__progressed {
                            __done = true;
                            return ::core::option::Option::None;
                        }
                    }
                })
            }
        }
    };
}
