//! `define_transducer!` public macro and named wrapper trait forwarders.

/// Defines a reusable named transducer factory function (`pub fn` / `pub async fn`) or nominal
/// wrapper type (`pub struct` / `pub async struct`).
///
/// # Examples
///
/// ```
/// use xform::{SyncTransducer, define_transducer};
///
/// define_transducer! {
///     pub fn top_sum(limit: usize): u32 => Result<u32, &'static str> {
///         ["take"] take(limit) =>
///         ["sum"]  reduce(0, |acc, x| *acc += x) =>
///     }
/// }
///
/// assert_eq!(top_sum(3).collect_sync([10, 20, 30, 40]), Ok(vec![60]));
/// ```
#[macro_export]
macro_rules! define_transducer {
    // 1a. `fn` factory with fallible `Result<Out, Err>`
    (
        $(#[$meta:meta])*
        $vis:vis fn $name:ident ( $($arg:ident : $arg_ty:ty),* $(,)? )
            : $in_ty:ty => Result < $out_ty:ty , $err_ty:ty >
        { $($body:tt)* }
    ) => {
        $crate::__xform_internal!(
            @define_fn_entry [$(#[$meta])*] ($vis) $name ( $($arg : $arg_ty),* )
            ($in_ty) ($out_ty) ($err_ty) auto { $($body)* }
        );
    };

    // 1b. `fn` factory with infallible `Out` (defaults `Err` to `Infallible`)
    (
        $(#[$meta:meta])*
        $vis:vis fn $name:ident ( $($arg:ident : $arg_ty:ty),* $(,)? )
            : $in_ty:ty => $out_ty:ty
        { $($body:tt)* }
    ) => {
        $crate::__xform_internal!(
            @define_fn_entry [$(#[$meta])*] ($vis) $name ( $($arg : $arg_ty),* )
            ($in_ty) ($out_ty) (::core::convert::Infallible) auto { $($body)* }
        );
    };

    // 2a. `async fn` factory with fallible `Result<Out, Err>`
    (
        $(#[$meta:meta])*
        $vis:vis async fn $name:ident ( $($arg:ident : $arg_ty:ty),* $(,)? )
            : $in_ty:ty => Result < $out_ty:ty , $err_ty:ty >
        { $($body:tt)* }
    ) => {
        $crate::__xform_define!(
            @fn_emit async_only
            [$(#[$meta])*] ($vis) $name ( $($arg : $arg_ty),* )
            ($in_ty) ($out_ty) ($err_ty) { $($body)* }
        );
    };

    // 2b. `async fn` factory with infallible `Out`
    (
        $(#[$meta:meta])*
        $vis:vis async fn $name:ident ( $($arg:ident : $arg_ty:ty),* $(,)? )
            : $in_ty:ty => $out_ty:ty
        { $($body:tt)* }
    ) => {
        $crate::__xform_define!(
            @fn_emit async_only
            [$(#[$meta])*] ($vis) $name ( $($arg : $arg_ty),* )
            ($in_ty) ($out_ty) (::core::convert::Infallible) { $($body)* }
        );
    };

    // 3a. Nominal `struct Name(args...)` wrapper with `Result<Out, Err>`
    (
        $(#[$meta:meta])*
        $vis:vis struct $name:ident ( $($arg:ident : $arg_ty:ty),* $(,)? )
            : $in_ty:ty => Result < $out_ty:ty , $err_ty:ty >
        { $($body:tt)* }
    ) => {
        $crate::__xform_internal!(
            @define_struct_entry [$(#[$meta])*] ($vis) $name ( $($arg : $arg_ty),* )
            ($in_ty) ($out_ty) ($err_ty) auto { $($body)* }
        );
    };

    // 3b. Nominal `struct Name(args...)` wrapper with infallible `Out`
    (
        $(#[$meta:meta])*
        $vis:vis struct $name:ident ( $($arg:ident : $arg_ty:ty),* $(,)? )
            : $in_ty:ty => $out_ty:ty
        { $($body:tt)* }
    ) => {
        $crate::__xform_internal!(
            @define_struct_entry [$(#[$meta])*] ($vis) $name ( $($arg : $arg_ty),* )
            ($in_ty) ($out_ty) (::core::convert::Infallible) auto { $($body)* }
        );
    };

    // 3c. Zero-arg nominal `struct Name : In => Result<Out, Err>` wrapper
    (
        $(#[$meta:meta])*
        $vis:vis struct $name:ident
            : $in_ty:ty => Result < $out_ty:ty , $err_ty:ty >
        { $($body:tt)* }
    ) => {
        $crate::__xform_internal!(
            @define_struct_entry [$(#[$meta])*] ($vis) $name ()
            ($in_ty) ($out_ty) ($err_ty) auto { $($body)* }
        );
    };

    // 3d. Zero-arg nominal `struct Name : In => Out` wrapper
    (
        $(#[$meta:meta])*
        $vis:vis struct $name:ident
            : $in_ty:ty => $out_ty:ty
        { $($body:tt)* }
    ) => {
        $crate::__xform_internal!(
            @define_struct_entry [$(#[$meta])*] ($vis) $name ()
            ($in_ty) ($out_ty) (::core::convert::Infallible) auto { $($body)* }
        );
    };

    // 3e. Explicit `async struct Name(args...)` wrapper with `Result<Out, Err>`
    (
        $(#[$meta:meta])*
        $vis:vis async struct $name:ident ( $($arg:ident : $arg_ty:ty),* $(,)? )
            : $in_ty:ty => Result < $out_ty:ty , $err_ty:ty >
        { $($body:tt)* }
    ) => {
        $crate::__xform_define!(
            @struct_emit async_only
            [$(#[$meta])*] ($vis) $name ( $($arg : $arg_ty),* )
            ($in_ty) ($out_ty) ($err_ty) { $($body)* }
        );
    };

    // 3f. Explicit `async struct Name(args...)` wrapper with infallible `Out`
    (
        $(#[$meta:meta])*
        $vis:vis async struct $name:ident ( $($arg:ident : $arg_ty:ty),* $(,)? )
            : $in_ty:ty => $out_ty:ty
        { $($body:tt)* }
    ) => {
        $crate::__xform_define!(
            @struct_emit async_only
            [$(#[$meta])*] ($vis) $name ( $($arg : $arg_ty),* )
            ($in_ty) ($out_ty) (::core::convert::Infallible) { $($body)* }
        );
    };
}

/// Internal item emitters for [`define_transducer!`].
#[doc(hidden)]
#[macro_export]
macro_rules! __xform_define {
    (@fn_emit sync_and_async
        [$(#[$meta:meta])*] ($vis:vis) $name:ident ( $($arg:ident : $arg_ty:ty),* )
        ($in_ty:ty) ($out_ty:ty) ($err_ty:ty) { $($body:tt)* }
    ) => {
        $(#[$meta])*
        #[must_use]
        $vis fn $name($($arg: $arg_ty),*) -> impl $crate::SyncTransducer<$in_ty, Out = $out_ty, Err = $err_ty>
            + $crate::AsyncTransducer<$in_ty, Out = $out_ty, Err = $err_ty>
            + $crate::Describe
        {
            #[derive(::core::fmt::Debug, ::core::clone::Clone, ::core::marker::Copy)]
            struct __Named<__T>(__T);

            $crate::__xform_define! { @impl_wrapper_sync __Named, ($in_ty), ($out_ty), ($err_ty) }
            $crate::__xform_define! { @impl_wrapper_async __Named, ($in_ty), ($out_ty), ($err_ty) }
            $crate::__xform_define! { @impl_wrapper_describe __Named, $name }

            __Named($crate::xform!($in_ty, $err_ty { $($body)* }))
        }
    };

    (@fn_emit async_only
        [$(#[$meta:meta])*] ($vis:vis) $name:ident ( $($arg:ident : $arg_ty:ty),* )
        ($in_ty:ty) ($out_ty:ty) ($err_ty:ty) { $($body:tt)* }
    ) => {
        $(#[$meta])*
        #[must_use]
        $vis fn $name($($arg: $arg_ty),*) -> impl $crate::AsyncTransducer<$in_ty, Out = $out_ty, Err = $err_ty>
            + $crate::Describe
        {
            #[derive(::core::fmt::Debug, ::core::clone::Clone, ::core::marker::Copy)]
            struct __Named<__T>(__T);

            $crate::__xform_define! { @impl_wrapper_async __Named, ($in_ty), ($out_ty), ($err_ty) }
            $crate::__xform_define! { @impl_wrapper_describe __Named, $name }

            __Named($crate::__xform_internal!(@entry_async ($in_ty), ($err_ty), $($body)*))
        }
    };

    (@struct_emit sync_and_async
        [$(#[$meta:meta])*] ($vis:vis) $name:ident ( $($arg:ident : $arg_ty:ty),* )
        ($in_ty:ty) ($out_ty:ty) ($err_ty:ty) { $($body:tt)* }
    ) => {
        $(#[$meta])*
        #[derive(::core::fmt::Debug, ::core::clone::Clone, ::core::marker::Copy)]
        $vis struct $name<__T = ()>(__T);

        impl $name<()> {
            /// Constructs a new fused transducer instance.
            #[must_use]
            $vis fn new($($arg: $arg_ty),*) -> $name<
                impl $crate::SyncTransducer<$in_ty, Out = $out_ty, Err = $err_ty>
                    + $crate::AsyncTransducer<$in_ty, Out = $out_ty, Err = $err_ty>
                    + $crate::Describe,
            > {
                $name($crate::xform!($in_ty, $err_ty { $($body)* }))
            }
        }

        $crate::__xform_define! { @impl_wrapper_sync $name, ($in_ty), ($out_ty), ($err_ty) }
        $crate::__xform_define! { @impl_wrapper_async $name, ($in_ty), ($out_ty), ($err_ty) }
        $crate::__xform_define! { @impl_wrapper_describe $name, $name }
    };

    (@struct_emit async_only
        [$(#[$meta:meta])*] ($vis:vis) $name:ident ( $($arg:ident : $arg_ty:ty),* )
        ($in_ty:ty) ($out_ty:ty) ($err_ty:ty) { $($body:tt)* }
    ) => {
        $(#[$meta])*
        #[derive(::core::fmt::Debug, ::core::clone::Clone, ::core::marker::Copy)]
        $vis struct $name<__T = ()>(__T);

        impl $name<()> {
            /// Constructs a new fused async transducer instance.
            #[must_use]
            $vis fn new($($arg: $arg_ty),*) -> $name<
                impl $crate::AsyncTransducer<$in_ty, Out = $out_ty, Err = $err_ty>
                    + $crate::Describe,
            > {
                $name($crate::__xform_internal!(@entry_async ($in_ty), ($err_ty), $($body)*))
            }
        }

        $crate::__xform_define! { @impl_wrapper_async $name, ($in_ty), ($out_ty), ($err_ty) }
        $crate::__xform_define! { @impl_wrapper_describe $name, $name }
    };

    (@impl_wrapper_describe $wrapper:ident, $name:ident) => {
        impl<__T> $crate::Describe for $wrapper<__T>
        where
            __T: $crate::Describe,
        {
            #[inline]
            fn describe(&self) -> $crate::PipelineDescriptor {
                let mut __desc = $crate::Describe::describe(&self.0);
                __desc.name = ::core::option::Option::Some(
                    $crate::__private::Cow::Borrowed(::core::stringify!($name)),
                );
                __desc
            }
        }
    };

    (@impl_wrapper_sync $name:ident, ($in_ty:ty), ($out_ty:ty), ($err_ty:ty)) => {
        impl<__T> $crate::SyncTransducer<$in_ty> for $name<__T>
        where
            __T: $crate::SyncTransducer<$in_ty, Out = $out_ty, Err = $err_ty>,
        {
            type Out = $out_ty;
            type Err = $err_ty;

            #[inline]
            fn push_sync<__F>(
                &mut self,
                val: $in_ty,
                on_item: __F,
            ) -> ::core::result::Result<$crate::StepFlow, Self::Err>
            where
                __F: ::core::ops::FnMut(Self::Out) -> ::core::result::Result<::core::ops::ControlFlow<()>, Self::Err>,
            {
                $crate::SyncTransducer::push_sync(&mut self.0, val, on_item)
            }

            #[inline]
            fn flush_sync<__F>(
                &mut self,
                on_item: __F,
            ) -> ::core::result::Result<$crate::StepFlow, Self::Err>
            where
                __F: ::core::ops::FnMut(Self::Out) -> ::core::result::Result<::core::ops::ControlFlow<()>, Self::Err>,
            {
                $crate::SyncTransducer::flush_sync(&mut self.0, on_item)
            }

            #[inline]
            fn drive_sync<__I, __F>(
                &mut self,
                upstream: __I,
                on_item: __F,
            ) -> ::core::result::Result<(), Self::Err>
            where
                __I: ::core::iter::IntoIterator<Item = $in_ty>,
                __F: ::core::ops::FnMut(Self::Out) -> ::core::result::Result<::core::ops::ControlFlow<()>, Self::Err>,
            {
                $crate::SyncTransducer::drive_sync(&mut self.0, upstream, on_item)
            }

            #[inline]
            fn into_iter_sync<__I>(
                self,
                upstream: __I,
            ) -> impl ::core::iter::Iterator<Item = ::core::result::Result<Self::Out, Self::Err>>
            where
                __I: ::core::iter::IntoIterator<Item = $in_ty>,
            {
                $crate::SyncTransducer::into_iter_sync(self.0, upstream)
            }

            #[inline]
            fn collect_sync<__I>(
                self,
                upstream: __I,
            ) -> ::core::result::Result<$crate::__private::Vec<Self::Out>, Self::Err>
            where
                __I: ::core::iter::IntoIterator<Item = $in_ty>,
            {
                $crate::SyncTransducer::collect_sync(self.0, upstream)
            }

            #[doc(hidden)]
            #[inline]
            fn __into_try_iter_sync<__I>(
                self,
                upstream: __I,
            ) -> impl ::core::iter::Iterator<Item = ::core::result::Result<Self::Out, Self::Err>>
            where
                __I: ::core::iter::IntoIterator<Item = ::core::result::Result<$in_ty, Self::Err>>,
            {
                $crate::SyncTransducer::__into_try_iter_sync(self.0, upstream)
            }
        }
    };

    (@impl_wrapper_async $name:ident, ($in_ty:ty), ($out_ty:ty), ($err_ty:ty)) => {
        impl<__T> $crate::AsyncTransducer<$in_ty> for $name<__T>
        where
            __T: $crate::AsyncTransducer<$in_ty, Out = $out_ty, Err = $err_ty>,
        {
            type Out = $out_ty;
            type Err = $err_ty;

            #[inline]
            fn push_async<__F, __Fut>(
                &mut self,
                val: $in_ty,
                on_item: __F,
            ) -> impl ::core::future::Future<Output = ::core::result::Result<$crate::StepFlow, Self::Err>> + ::core::marker::Send
            where
                __F: ::core::ops::FnMut(Self::Out) -> __Fut + ::core::marker::Send,
                __Fut: ::core::future::Future<Output = ::core::result::Result<::core::ops::ControlFlow<()>, Self::Err>> + ::core::marker::Send,
            {
                $crate::AsyncTransducer::push_async(&mut self.0, val, on_item)
            }

            #[inline]
            fn flush_async<__F, __Fut>(
                &mut self,
                on_item: __F,
            ) -> impl ::core::future::Future<Output = ::core::result::Result<$crate::StepFlow, Self::Err>> + ::core::marker::Send
            where
                __F: ::core::ops::FnMut(Self::Out) -> __Fut + ::core::marker::Send,
                __Fut: ::core::future::Future<Output = ::core::result::Result<::core::ops::ControlFlow<()>, Self::Err>> + ::core::marker::Send,
            {
                $crate::AsyncTransducer::flush_async(&mut self.0, on_item)
            }

            #[doc(hidden)]
            #[inline]
            fn __push_sink_async<__S>(
                &mut self,
                val: $in_ty,
                sink: &mut __S,
            ) -> impl ::core::future::Future<Output = ::core::result::Result<$crate::StepFlow, Self::Err>> + ::core::marker::Send
            where
                $in_ty: ::core::marker::Send,
                __S: $crate::__private::AsyncSink<Self::Out, Err = Self::Err>,
            {
                $crate::AsyncTransducer::__push_sink_async(&mut self.0, val, sink)
            }

            #[doc(hidden)]
            #[inline]
            fn __flush_sink_async<__S>(
                &mut self,
                sink: &mut __S,
            ) -> impl ::core::future::Future<Output = ::core::result::Result<$crate::StepFlow, Self::Err>> + ::core::marker::Send
            where
                __S: $crate::__private::AsyncSink<Self::Out, Err = Self::Err>,
            {
                $crate::AsyncTransducer::__flush_sink_async(&mut self.0, sink)
            }

            #[cfg(feature = "std")]
            #[inline]
            fn next_deadline(&self) -> ::core::option::Option<::std::time::Instant> {
                $crate::AsyncTransducer::next_deadline(&self.0)
            }

            #[cfg(feature = "std")]
            #[inline]
            fn poll_timeout_async<__F, __Fut>(
                &mut self,
                now: ::std::time::Instant,
                on_item: __F,
            ) -> impl ::core::future::Future<Output = ::core::result::Result<$crate::StepFlow, Self::Err>> + ::core::marker::Send
            where
                __F: ::core::ops::FnMut(Self::Out) -> __Fut + ::core::marker::Send,
                __Fut: ::core::future::Future<Output = ::core::result::Result<::core::ops::ControlFlow<()>, Self::Err>> + ::core::marker::Send,
            {
                $crate::AsyncTransducer::poll_timeout_async(&mut self.0, now, on_item)
            }

            #[cfg(feature = "std")]
            #[doc(hidden)]
            #[inline]
            fn __poll_timeout_sink_async<__S>(
                &mut self,
                now: ::std::time::Instant,
                sink: &mut __S,
            ) -> impl ::core::future::Future<Output = ::core::result::Result<$crate::StepFlow, Self::Err>> + ::core::marker::Send
            where
                __S: $crate::__private::AsyncSink<Self::Out, Err = Self::Err>,
            {
                $crate::AsyncTransducer::__poll_timeout_sink_async(&mut self.0, now, sink)
            }
        }
    };
}
