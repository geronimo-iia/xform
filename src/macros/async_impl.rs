//! `AsyncTransducer` trait implementation shell for generated `__Xform` state machines.

/// Emits the `AsyncTransducer` implementation delegating method bodies to `__xform_push!`.
#[doc(hidden)]
#[macro_export]
macro_rules! __xform_async_impl {
    (
        ($xform_ty:ident) ($out_ty:ty) [$($params:ident)*] [$($abounds:tt)*]
        [$($ops_acc:ty),*] [$($st_acc:ty),*] [$($ir:tt)*]
    ) => {
        #[allow(clippy::all, clippy::pedantic, unused_mut)]
        impl<__In, __Err $(, $params)*> $crate::AsyncTransducer<__In>
            for $xform_ty<
                __In,
                __Err,
                $crate::__xform_nested_ty!($($ops_acc),*),
                $crate::__xform_nested_ty!($($st_acc),*),
            >
        where
            $($abounds)*
        {
            type Out = $out_ty;
            type Err = __Err;

            #[inline]
            fn push_async<__SinkF, __SinkFut>(
                &mut self,
                __val: __In,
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
                    let mut __flow = $crate::StepFlow::Continue;
                    '__item: {
                        $crate::__xform_push!(
                            @step self, __val, '__item, __flow, (closure_sink __on_item), $($ir)*
                        );
                    }
                    ::core::result::Result::Ok(__flow)
                }
            }

            #[inline]
            fn flush_async<__SinkF, __SinkFut>(
                &mut self,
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
                    let _ = &mut __on_item;
                    $crate::__xform_push!(@flush self, (closure_sink __on_item), $($ir)*);
                    ::core::result::Result::Ok($crate::StepFlow::Continue)
                }
            }

            #[doc(hidden)]
            #[inline]
            fn __push_sink_async<__Sink>(
                &mut self,
                __val: __In,
                __sink: &mut __Sink,
            ) -> impl ::core::future::Future<Output = ::core::result::Result<$crate::StepFlow, Self::Err>>
                + ::core::marker::Send
            where
                __In: ::core::marker::Send,
                __Sink: $crate::__private::AsyncSink<Self::Out, Err = Self::Err>,
            {
                async move {
                    let mut __flow = $crate::StepFlow::Continue;
                    '__item: {
                        $crate::__xform_push!(
                            @step self, __val, '__item, __flow, (trait_sink __sink), $($ir)*
                        );
                    }
                    ::core::result::Result::Ok(__flow)
                }
            }

            #[doc(hidden)]
            #[inline]
            fn __flush_sink_async<__Sink>(
                &mut self,
                __sink: &mut __Sink,
            ) -> impl ::core::future::Future<Output = ::core::result::Result<$crate::StepFlow, Self::Err>>
                + ::core::marker::Send
            where
                __Sink: $crate::__private::AsyncSink<Self::Out, Err = Self::Err>,
            {
                async move {
                    let _ = &mut *__sink;
                    $crate::__xform_push!(@flush self, (trait_sink __sink), $($ir)*);
                    ::core::result::Result::Ok($crate::StepFlow::Continue)
                }
            }

            #[cfg(feature = "std")]
            #[inline]
            fn next_deadline(&self) -> ::core::option::Option<::std::time::Instant> {
                let mut __min: ::core::option::Option<::std::time::Instant> =
                    ::core::option::Option::None;
                $crate::__xform_push!(@next_deadline self, __min, $($ir)*);
                __min
            }

            #[cfg(feature = "std")]
            #[inline]
            fn poll_timeout_async<__SinkF, __SinkFut>(
                &mut self,
                __now: ::std::time::Instant,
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
                    let _ = (__now, &mut __on_item);
                    $crate::__xform_push!(
                        @poll_timeout self, __now, (closure_sink __on_item), $($ir)*
                    );
                    ::core::result::Result::Ok($crate::StepFlow::Continue)
                }
            }

            #[cfg(feature = "std")]
            #[doc(hidden)]
            #[inline]
            fn __poll_timeout_sink_async<__Sink>(
                &mut self,
                __now: ::std::time::Instant,
                __sink: &mut __Sink,
            ) -> impl ::core::future::Future<Output = ::core::result::Result<$crate::StepFlow, Self::Err>>
                + ::core::marker::Send
            where
                __Sink: $crate::__private::AsyncSink<Self::Out, Err = Self::Err>,
            {
                async move {
                    let _ = (__now, &mut *__sink);
                    $crate::__xform_push!(
                        @poll_timeout self, __now, (trait_sink __sink), $($ir)*
                    );
                    ::core::result::Result::Ok($crate::StepFlow::Continue)
                }
            }
        }
    };
}
