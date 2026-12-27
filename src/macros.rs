//! Multi-pass compile-time loop-fusing macro compiler (`xform!` and `define_transducer!`).

/// Compiles an inline monadic transducer pipeline into a flat, zero-allocation state machine.
///
/// Pipelines without `*_async` stages automatically implement **both**
/// [`SyncTransducer`](crate::SyncTransducer) and [`AsyncTransducer`](crate::AsyncTransducer).
/// Pipelines containing async stages (`map_async`, `and_then_async`, `filter_map_async`,
/// `try_filter_map_async`) implement [`AsyncTransducer`](crate::AsyncTransducer).
///
/// When `$err_ty` is omitted (`xform!(InType { ... })`), the error type defaults to
/// [`core::convert::Infallible`]. Every stage optionally accepts a leading `["stage_label"]`
/// annotation.
///
/// # Examples
///
/// ```
/// use xform::{SyncTransducer, xform};
///
/// let pipe = xform!(u32 {
///     ["expand"] flat_map(|n| [n, n * 10]) =>
///     ["even"]   filter(|x| *x % 2 == 0) =>
///     ["inc"]    map(|x| x + 1) =>
/// });
///
/// let out = pipe.collect_sync([1, 2, 3]).unwrap();
/// assert_eq!(out, vec![11, 3, 21, 31]);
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

/// Defines a reusable named transducer factory function (`pub fn` / `pub async fn`) or nominal
/// wrapper type (`pub struct` / `pub async struct`).
///
/// # Examples
///
/// ```
/// use xform::{SyncTransducer, define_transducer};
///
/// define_transducer! {
///     pub fn above_threshold(min: u32): u32 => Result<u32, &'static str> {
///         ["check"] try_map(move |x| if x >= min { Ok(x * 2) } else { Err("too_low") }) =>
///     }
/// }
///
/// assert_eq!(above_threshold(5).collect_sync([5, 6]), Ok(vec![10, 12]));
/// assert_eq!(above_threshold(5).collect_sync([5, 3]), Err("too_low"));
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
        $crate::__xform_internal!(
            @define_fn_emit async_only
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
        $crate::__xform_internal!(
            @define_fn_emit async_only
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
        $crate::__xform_internal!(
            @define_struct_emit async_only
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
        $crate::__xform_internal!(
            @define_struct_emit async_only
            [$(#[$meta])*] ($vis) $name ( $($arg : $arg_ty),* )
            ($in_ty) ($out_ty) (::core::convert::Infallible) { $($body)* }
        );
    };
}

/// Internal multi-pass compiler for [`xform!`] and [`define_transducer!`].
#[doc(hidden)]
#[macro_export]
macro_rules! __xform_internal {
    // =========================================================================
    // ENTRY & PASS 0: `@normalize` (Strip/preserve optional `["label"]` tags)
    // =========================================================================
    (@entry ($in_ty:ty), ($err_ty:ty), $($body:tt)*) => {
        $crate::__xform_internal!(@normalize xform_expr (($in_ty), ($err_ty)) [] $($body)*)
    };

    (@define_fn_entry [$($meta:tt)*] ($vis:vis) $name:ident ($($args:tt)*)
        ($in_ty:ty) ($out_ty:ty) ($err_ty:ty) auto { $($body:tt)* }
    ) => {
        $crate::__xform_internal! {
            @normalize (define_fn [$($meta)*] ($vis) $name ($($args)*) ($in_ty) ($out_ty) ($err_ty) { $($body)* })
            () [] $($body)*
        }
    };

    (@define_struct_entry [$($meta:tt)*] ($vis:vis) $name:ident ($($args:tt)*)
        ($in_ty:ty) ($out_ty:ty) ($err_ty:ty) auto { $($body:tt)* }
    ) => {
        $crate::__xform_internal! {
            @normalize (define_struct [$($meta)*] ($vis) $name ($($args)*) ($in_ty) ($out_ty) ($err_ty) { $($body)* })
            () [] $($body)*
        }
    };

    // Base case: finished normalizing all stages
    (@normalize $target:tt $ctx:tt [$($stages:tt)*]) => {
        $crate::__xform_internal! { @dispatch_mode $target $ctx [$($stages)*] [$($stages)*] }
    };

    // Labeled stage followed by `=>`
    (@normalize $target:tt $ctx:tt [$($acc:tt)*] [$lbl:literal] $op:ident ( $($op_args:tt)* ) => $($rest:tt)*) => {
        $crate::__xform_internal! {
            @normalize_one $target $ctx [$($acc)*] ($lbl) $op ( $($op_args)* ) [ $($rest)* ]
        }
    };
    // Labeled final stage without trailing `=>`
    (@normalize $target:tt $ctx:tt [$($acc:tt)*] [$lbl:literal] $op:ident ( $($op_args:tt)* )) => {
        $crate::__xform_internal! {
            @normalize_one $target $ctx [$($acc)*] ($lbl) $op ( $($op_args)* ) []
        }
    };
    // Unlabeled stage followed by `=>`
    (@normalize $target:tt $ctx:tt [$($acc:tt)*] $op:ident ( $($op_args:tt)* ) => $($rest:tt)*) => {
        $crate::__xform_internal! {
            @normalize_one $target $ctx [$($acc)*] () $op ( $($op_args)* ) [ $($rest)* ]
        }
    };
    // Unlabeled final stage without trailing `=>`
    (@normalize $target:tt $ctx:tt [$($acc:tt)*] $op:ident ( $($op_args:tt)* )) => {
        $crate::__xform_internal! {
            @normalize_one $target $ctx [$($acc)*] () $op ( $($op_args)* ) []
        }
    };
    // Unrecognized syntax fallback
    (@normalize $target:tt $ctx:tt [$($acc:tt)*] $($bad:tt)+) => {
        ::core::compile_error!(::core::concat!(
            "xform!: unrecognized pipeline stage syntax near `",
            ::core::stringify!($($bad)+),
            "`"
        ));
    };

    // Canonicalize individual operators and aliases
    (@normalize_one $target:tt $ctx:tt [$($acc:tt)*] ($($lbl:literal)?) map($f:expr) [$($rest:tt)*]) => {
        $crate::__xform_internal! { @normalize $target $ctx [$($acc)* [($($lbl)?) "map" map($f)]] $($rest)* }
    };
    (@normalize_one $target:tt $ctx:tt [$($acc:tt)*] ($($lbl:literal)?) filter($f:expr) [$($rest:tt)*]) => {
        $crate::__xform_internal! { @normalize $target $ctx [$($acc)* [($($lbl)?) "filter" filter($f)]] $($rest)* }
    };
    (@normalize_one $target:tt $ctx:tt [$($acc:tt)*] ($($lbl:literal)?) filter_map($f:expr) [$($rest:tt)*]) => {
        $crate::__xform_internal! { @normalize $target $ctx [$($acc)* [($($lbl)?) "filter_map" filter_map($f)]] $($rest)* }
    };
    (@normalize_one $target:tt $ctx:tt [$($acc:tt)*] ($($lbl:literal)?) inspect($f:expr) [$($rest:tt)*]) => {
        $crate::__xform_internal! { @normalize $target $ctx [$($acc)* [($($lbl)?) "inspect" inspect($f)]] $($rest)* }
    };
    (@normalize_one $target:tt $ctx:tt [$($acc:tt)*] ($($lbl:literal)?) tap($f:expr) [$($rest:tt)*]) => {
        $crate::__xform_internal! { @normalize $target $ctx [$($acc)* [($($lbl)?) "tap" inspect($f)]] $($rest)* }
    };
    (@normalize_one $target:tt $ctx:tt [$($acc:tt)*] ($($lbl:literal)?) try_map($f:expr) [$($rest:tt)*]) => {
        $crate::__xform_internal! { @normalize $target $ctx [$($acc)* [($($lbl)?) "try_map" try_map($f)]] $($rest)* }
    };
    (@normalize_one $target:tt $ctx:tt [$($acc:tt)*] ($($lbl:literal)?) and_then($f:expr) [$($rest:tt)*]) => {
        $crate::__xform_internal! { @normalize $target $ctx [$($acc)* [($($lbl)?) "and_then" try_map($f)]] $($rest)* }
    };
    (@normalize_one $target:tt $ctx:tt [$($acc:tt)*] ($($lbl:literal)?) try_filter($f:expr) [$($rest:tt)*]) => {
        $crate::__xform_internal! { @normalize $target $ctx [$($acc)* [($($lbl)?) "try_filter" try_filter($f)]] $($rest)* }
    };
    (@normalize_one $target:tt $ctx:tt [$($acc:tt)*] ($($lbl:literal)?) flat_map($f:expr) [$($rest:tt)*]) => {
        $crate::__xform_internal! { @normalize $target $ctx [$($acc)* [($($lbl)?) "flat_map" flat_map($f)]] $($rest)* }
    };
    (@normalize_one $target:tt $ctx:tt [$($acc:tt)*] ($($lbl:literal)?) flatten() [$($rest:tt)*]) => {
        $crate::__xform_internal! { @normalize $target $ctx [$($acc)* [($($lbl)?) "flatten" flatten()]] $($rest)* }
    };
    (@normalize_one $target:tt $ctx:tt [$($acc:tt)*] ($($lbl:literal)?) map_async($f:expr) [$($rest:tt)*]) => {
        $crate::__xform_internal! { @normalize $target $ctx [$($acc)* [($($lbl)?) "map_async" map_async($f)]] $($rest)* }
    };
    (@normalize_one $target:tt $ctx:tt [$($acc:tt)*] ($($lbl:literal)?) and_then_async($f:expr) [$($rest:tt)*]) => {
        $crate::__xform_internal! { @normalize $target $ctx [$($acc)* [($($lbl)?) "and_then_async" and_then_async($f)]] $($rest)* }
    };
    (@normalize_one $target:tt $ctx:tt [$($acc:tt)*] ($($lbl:literal)?) filter_map_async($f:expr) [$($rest:tt)*]) => {
        $crate::__xform_internal! { @normalize $target $ctx [$($acc)* [($($lbl)?) "filter_map_async" filter_map_async($f)]] $($rest)* }
    };
    (@normalize_one $target:tt $ctx:tt [$($acc:tt)*] ($($lbl:literal)?) try_filter_map_async($f:expr) [$($rest:tt)*]) => {
        $crate::__xform_internal! { @normalize $target $ctx [$($acc)* [($($lbl)?) "try_filter_map_async" try_filter_map_async($f)]] $($rest)* }
    };
    (@normalize_one $target:tt $ctx:tt [$($acc:tt)*] ($($lbl:literal)?) $unknown:ident ($($args:tt)*) [$($rest:tt)*]) => {
        ::core::compile_error!(::core::concat!(
            "xform!: unknown operator or invalid arguments: `",
            ::core::stringify!($unknown($($args)*)),
            "`"
        ));
    };

    // =========================================================================
    // PASS 1: `@dispatch_mode` (Detect `*_async` stages)
    // =========================================================================
    (@dispatch_mode $target:tt $ctx:tt $all:tt [[($($l:literal)?) $s:literal map_async($f:expr)] $($rest:tt)*]) => {
        $crate::__xform_internal! { @route_mode async_only $target $ctx $all }
    };
    (@dispatch_mode $target:tt $ctx:tt $all:tt [[($($l:literal)?) $s:literal and_then_async($f:expr)] $($rest:tt)*]) => {
        $crate::__xform_internal! { @route_mode async_only $target $ctx $all }
    };
    (@dispatch_mode $target:tt $ctx:tt $all:tt [[($($l:literal)?) $s:literal filter_map_async($f:expr)] $($rest:tt)*]) => {
        $crate::__xform_internal! { @route_mode async_only $target $ctx $all }
    };
    (@dispatch_mode $target:tt $ctx:tt $all:tt [[($($l:literal)?) $s:literal try_filter_map_async($f:expr)] $($rest:tt)*]) => {
        $crate::__xform_internal! { @route_mode async_only $target $ctx $all }
    };
    (@dispatch_mode $target:tt $ctx:tt $all:tt [$head:tt $($rest:tt)*]) => {
        $crate::__xform_internal! { @dispatch_mode $target $ctx $all [$($rest)*] }
    };
    (@dispatch_mode $target:tt $ctx:tt $all:tt []) => {
        $crate::__xform_internal! { @route_mode sync_and_async $target $ctx $all }
    };

    // Route resolved dispatch mode to either `xform!` expression or `define_transducer!` item
    (@route_mode $mode:ident xform_expr (($in_ty:ty), ($err_ty:ty)) [$($stages:tt)*]) => {
        $crate::__xform_internal!(
            @pool_entry $mode ($in_ty) ($err_ty) [$($stages)*]
        )
    };
    (@route_mode $mode:ident
        (define_fn [$($meta:tt)*] ($vis:vis) $name:ident ($($args:tt)*) ($in_ty:ty) ($out_ty:ty) ($err_ty:ty) { $($body:tt)* })
        () $all:tt
    ) => {
        $crate::__xform_internal!(
            @define_fn_emit $mode [$($meta)*] ($vis) $name ($($args)*) ($in_ty) ($out_ty) ($err_ty) { $($body)* }
        );
    };
    (@route_mode $mode:ident
        (define_struct [$($meta:tt)*] ($vis:vis) $name:ident ($($args:tt)*) ($in_ty:ty) ($out_ty:ty) ($err_ty:ty) { $($body:tt)* })
        () $all:tt
    ) => {
        $crate::__xform_internal!(
            @define_struct_emit $mode [$($meta)*] ($vis) $name ($($args)*) ($in_ty) ($out_ty) ($err_ty) { $($body)* }
        );
    };

    // =========================================================================
    // `define_transducer!` ITEM EMITTERS
    // =========================================================================
    (@define_fn_emit sync_and_async
        [$(#[$meta:meta])*] ($vis:vis) $name:ident ( $($arg:ident : $arg_ty:ty),* )
        ($in_ty:ty) ($out_ty:ty) ($err_ty:ty) { $($body:tt)* }
    ) => {
        $(#[$meta])*
        #[must_use]
        $vis fn $name($($arg: $arg_ty),*) -> impl $crate::SyncTransducer<$in_ty, Out = $out_ty, Err = $err_ty>
            + $crate::AsyncTransducer<$in_ty, Out = $out_ty, Err = $err_ty>
        {
            $crate::xform!($in_ty, $err_ty { $($body)* })
        }
    };

    (@define_fn_emit async_only
        [$(#[$meta:meta])*] ($vis:vis) $name:ident ( $($arg:ident : $arg_ty:ty),* )
        ($in_ty:ty) ($out_ty:ty) ($err_ty:ty) { $($body:tt)* }
    ) => {
        $(#[$meta])*
        #[must_use]
        $vis fn $name($($arg: $arg_ty),*) -> impl $crate::AsyncTransducer<$in_ty, Out = $out_ty, Err = $err_ty> {
            $crate::xform!($in_ty, $err_ty { $($body)* })
        }
    };

    (@define_struct_emit sync_and_async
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
                    + $crate::AsyncTransducer<$in_ty, Out = $out_ty, Err = $err_ty>,
            > {
                $name($crate::xform!($in_ty, $err_ty { $($body)* }))
            }
        }

        $crate::__xform_internal! { @impl_wrapper_sync $name, ($in_ty), ($out_ty), ($err_ty) }
        $crate::__xform_internal! { @impl_wrapper_async $name, ($in_ty), ($out_ty), ($err_ty) }
    };

    (@define_struct_emit async_only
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
                impl $crate::AsyncTransducer<$in_ty, Out = $out_ty, Err = $err_ty>,
            > {
                $name($crate::xform!($in_ty, $err_ty { $($body)* }))
            }
        }

        $crate::__xform_internal! { @impl_wrapper_async $name, ($in_ty), ($out_ty), ($err_ty) }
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
            ) -> ::core::result::Result<::alloc::vec::Vec<Self::Out>, Self::Err>
            where
                __I: ::core::iter::IntoIterator<Item = $in_ty>,
            {
                $crate::SyncTransducer::collect_sync(self.0, upstream)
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
        }
    };

    // =========================================================================
    // PASS 2: 64-STAGE DISTINCT GENERIC PARAMETER POOL + `@analyze`
    // =========================================================================
    (@pool_entry $mode:ident ($in_ty:ty) ($err_ty:ty) [$($stages:tt)*]) => {
        $crate::__xform_internal!(
            @analyze
            $mode
            ($in_ty)
            ($err_ty)
            __In
            [
                (__F0, __T0, __U0)   (__F1, __T1, __U1)   (__F2, __T2, __U2)   (__F3, __T3, __U3)
                (__F4, __T4, __U4)   (__F5, __T5, __U5)   (__F6, __T6, __U6)   (__F7, __T7, __U7)
                (__F8, __T8, __U8)   (__F9, __T9, __U9)   (__F10, __T10, __U10) (__F11, __T11, __U11)
                (__F12, __T12, __U12) (__F13, __T13, __U13) (__F14, __T14, __U14) (__F15, __T15, __U15)
                (__F16, __T16, __U16) (__F17, __T17, __U17) (__F18, __T18, __U18) (__F19, __T19, __U19)
                (__F20, __T20, __U20) (__F21, __T21, __U21) (__F22, __T22, __U22) (__F23, __T23, __U23)
                (__F24, __T24, __U24) (__F25, __T25, __U25) (__F26, __T26, __U26) (__F27, __T27, __U27)
                (__F28, __T28, __U28) (__F29, __T29, __U29) (__F30, __T30, __U30) (__F31, __T31, __U31)
                (__F32, __T32, __U32) (__F33, __T33, __U33) (__F34, __T34, __U34) (__F35, __T35, __U35)
                (__F36, __T36, __U36) (__F37, __T37, __U37) (__F38, __T38, __U38) (__F39, __T39, __U39)
                (__F40, __T40, __U40) (__F41, __T41, __U41) (__F42, __T42, __U42) (__F43, __T43, __U43)
                (__F44, __T44, __U44) (__F45, __T45, __U45) (__F46, __T46, __U46) (__F47, __T47, __U47)
                (__F48, __T48, __U48) (__F49, __T49, __U49) (__F50, __T50, __U50) (__F51, __T51, __U51)
                (__F52, __T52, __U52) (__F53, __T53, __U53) (__F54, __T54, __U54) (__F55, __T55, __U55)
                (__F56, __T56, __U56) (__F57, __T57, __U57) (__F58, __T58, __U58) (__F59, __T59, __U59)
                (__F60, __T60, __U60) (__F61, __T61, __U61) (__F62, __T62, __U62) (__F63, __T63, __U63)
            ]
            [] // used generic params
            [] // sync where bounds
            [__In: ::core::marker::Send, __Err: ::core::marker::Send,] // async where bounds
            [] // ops_ty tags
            [] // state_ty tags
            [$($stages)*] // all stages preserved for codegen
            [$($stages)*] // remaining stages to analyze
        )
    };

    // `@analyze` arms: thread `$cur_ty`, accumulate generic params, sync/async bounds, and tuple item lists
    (
        @analyze $mode:ident ($in_ty:ty) ($err_ty:ty) $cur_ty:ty
        [($F:ident, $T:ident, $U:ident) $($pool:tt)*]
        [$($params:ident)*] [$($sbounds:tt)*] [$($abounds:tt)*]
        [$($ops_acc:ty),*] [$($st_acc:ty),*]
        $all:tt [[($($l:literal)?) $s:literal map($f:expr)] $($rest:tt)*]
    ) => {
        $crate::__xform_internal!(
            @analyze $mode ($in_ty) ($err_ty) $T
            [$($pool)*]
            [$($params)* $F $T]
            [$($sbounds)* $F: ::core::ops::FnMut($cur_ty) -> $T,]
            [$($abounds)* $F: ::core::ops::FnMut($cur_ty) -> $T + ::core::marker::Send, $T: ::core::marker::Send,]
            [$($ops_acc,)* $F]
            [$($st_acc),*]
            $all [$($rest)*]
        )
    };

    (
        @analyze $mode:ident ($in_ty:ty) ($err_ty:ty) $cur_ty:ty
        [($F:ident, $T:ident, $U:ident) $($pool:tt)*]
        [$($params:ident)*] [$($sbounds:tt)*] [$($abounds:tt)*]
        [$($ops_acc:ty),*] [$($st_acc:ty),*]
        $all:tt [[($($l:literal)?) $s:literal filter($f:expr)] $($rest:tt)*]
    ) => {
        $crate::__xform_internal!(
            @analyze $mode ($in_ty) ($err_ty) $cur_ty
            [$($pool)*]
            [$($params)* $F]
            [$($sbounds)* $F: ::core::ops::FnMut(&$cur_ty) -> bool,]
            [$($abounds)* $F: ::core::ops::FnMut(&$cur_ty) -> bool + ::core::marker::Send,]
            [$($ops_acc,)* $F]
            [$($st_acc),*]
            $all [$($rest)*]
        )
    };

    (
        @analyze $mode:ident ($in_ty:ty) ($err_ty:ty) $cur_ty:ty
        [($F:ident, $T:ident, $U:ident) $($pool:tt)*]
        [$($params:ident)*] [$($sbounds:tt)*] [$($abounds:tt)*]
        [$($ops_acc:ty),*] [$($st_acc:ty),*]
        $all:tt [[($($l:literal)?) $s:literal filter_map($f:expr)] $($rest:tt)*]
    ) => {
        $crate::__xform_internal!(
            @analyze $mode ($in_ty) ($err_ty) $T
            [$($pool)*]
            [$($params)* $F $T]
            [$($sbounds)* $F: ::core::ops::FnMut($cur_ty) -> ::core::option::Option<$T>,]
            [$($abounds)* $F: ::core::ops::FnMut($cur_ty) -> ::core::option::Option<$T> + ::core::marker::Send, $T: ::core::marker::Send,]
            [$($ops_acc,)* $F]
            [$($st_acc),*]
            $all [$($rest)*]
        )
    };

    (
        @analyze $mode:ident ($in_ty:ty) ($err_ty:ty) $cur_ty:ty
        [($F:ident, $T:ident, $U:ident) $($pool:tt)*]
        [$($params:ident)*] [$($sbounds:tt)*] [$($abounds:tt)*]
        [$($ops_acc:ty),*] [$($st_acc:ty),*]
        $all:tt [[($($l:literal)?) $s:literal inspect($f:expr)] $($rest:tt)*]
    ) => {
        $crate::__xform_internal!(
            @analyze $mode ($in_ty) ($err_ty) $cur_ty
            [$($pool)*]
            [$($params)* $F]
            [$($sbounds)* $F: ::core::ops::FnMut(&$cur_ty),]
            [$($abounds)* $F: ::core::ops::FnMut(&$cur_ty) + ::core::marker::Send,]
            [$($ops_acc,)* $F]
            [$($st_acc),*]
            $all [$($rest)*]
        )
    };

    (
        @analyze $mode:ident ($in_ty:ty) ($err_ty:ty) $cur_ty:ty
        [($F:ident, $T:ident, $U:ident) $($pool:tt)*]
        [$($params:ident)*] [$($sbounds:tt)*] [$($abounds:tt)*]
        [$($ops_acc:ty),*] [$($st_acc:ty),*]
        $all:tt [[($($l:literal)?) $s:literal try_map($f:expr)] $($rest:tt)*]
    ) => {
        $crate::__xform_internal!(
            @analyze $mode ($in_ty) ($err_ty) $T
            [$($pool)*]
            [$($params)* $F $T]
            [$($sbounds)* $F: ::core::ops::FnMut($cur_ty) -> ::core::result::Result<$T, __Err>,]
            [$($abounds)* $F: ::core::ops::FnMut($cur_ty) -> ::core::result::Result<$T, __Err> + ::core::marker::Send, $T: ::core::marker::Send,]
            [$($ops_acc,)* $F]
            [$($st_acc),*]
            $all [$($rest)*]
        )
    };

    (
        @analyze $mode:ident ($in_ty:ty) ($err_ty:ty) $cur_ty:ty
        [($F:ident, $T:ident, $U:ident) $($pool:tt)*]
        [$($params:ident)*] [$($sbounds:tt)*] [$($abounds:tt)*]
        [$($ops_acc:ty),*] [$($st_acc:ty),*]
        $all:tt [[($($l:literal)?) $s:literal try_filter($f:expr)] $($rest:tt)*]
    ) => {
        $crate::__xform_internal!(
            @analyze $mode ($in_ty) ($err_ty) $cur_ty
            [$($pool)*]
            [$($params)* $F]
            [$($sbounds)* $F: ::core::ops::FnMut(&$cur_ty) -> ::core::result::Result<bool, __Err>,]
            [$($abounds)* $F: ::core::ops::FnMut(&$cur_ty) -> ::core::result::Result<bool, __Err> + ::core::marker::Send,]
            [$($ops_acc,)* $F]
            [$($st_acc),*]
            $all [$($rest)*]
        )
    };

    (
        @analyze $mode:ident ($in_ty:ty) ($err_ty:ty) $cur_ty:ty
        [($F:ident, $T:ident, $U:ident) $($pool:tt)*]
        [$($params:ident)*] [$($sbounds:tt)*] [$($abounds:tt)*]
        [$($ops_acc:ty),*] [$($st_acc:ty),*]
        $all:tt [[($($l:literal)?) $s:literal flat_map($f:expr)] $($rest:tt)*]
    ) => {
        $crate::__xform_internal!(
            @analyze $mode ($in_ty) ($err_ty) <$T as ::core::iter::IntoIterator>::Item
            [$($pool)*]
            [$($params)* $F $T]
            [$($sbounds)* $F: ::core::ops::FnMut($cur_ty) -> $T, $T: ::core::iter::IntoIterator,]
            [
                $($abounds)*
                $F: ::core::ops::FnMut($cur_ty) -> $T + ::core::marker::Send,
                $T: ::core::iter::IntoIterator,
                <$T as ::core::iter::IntoIterator>::IntoIter: ::core::marker::Send,
                <$T as ::core::iter::IntoIterator>::Item: ::core::marker::Send,
            ]
            [$($ops_acc,)* $F]
            [$($st_acc,)* ::core::option::Option<<$T as ::core::iter::IntoIterator>::IntoIter>]
            $all [$($rest)*]
        )
    };

    (
        @analyze $mode:ident ($in_ty:ty) ($err_ty:ty) $cur_ty:ty
        [$($pool:tt)*]
        [$($params:ident)*] [$($sbounds:tt)*] [$($abounds:tt)*]
        [$($ops_acc:ty),*] [$($st_acc:ty),*]
        $all:tt [[($($l:literal)?) $s:literal flatten()] $($rest:tt)*]
    ) => {
        $crate::__xform_internal!(
            @analyze $mode ($in_ty) ($err_ty) <$cur_ty as ::core::iter::IntoIterator>::Item
            [$($pool)*]
            [$($params)*]
            [$($sbounds)* $cur_ty: ::core::iter::IntoIterator,]
            [
                $($abounds)*
                $cur_ty: ::core::iter::IntoIterator,
                <$cur_ty as ::core::iter::IntoIterator>::IntoIter: ::core::marker::Send,
                <$cur_ty as ::core::iter::IntoIterator>::Item: ::core::marker::Send,
            ]
            [$($ops_acc),*]
            [$($st_acc,)* ::core::option::Option<<$cur_ty as ::core::iter::IntoIterator>::IntoIter>]
            $all [$($rest)*]
        )
    };

    (
        @analyze $mode:ident ($in_ty:ty) ($err_ty:ty) $cur_ty:ty
        [($F:ident, $T:ident, $U:ident) $($pool:tt)*]
        [$($params:ident)*] [$($sbounds:tt)*] [$($abounds:tt)*]
        [$($ops_acc:ty),*] [$($st_acc:ty),*]
        $all:tt [[($($l:literal)?) $s:literal map_async($f:expr)] $($rest:tt)*]
    ) => {
        $crate::__xform_internal!(
            @analyze $mode ($in_ty) ($err_ty) $U
            [$($pool)*]
            [$($params)* $F $T $U]
            [$($sbounds)*]
            [
                $($abounds)*
                $F: ::core::ops::FnMut($cur_ty) -> $T + ::core::marker::Send,
                $T: ::core::future::Future<Output = $U> + ::core::marker::Send,
                $U: ::core::marker::Send,
            ]
            [$($ops_acc,)* $F]
            [$($st_acc),*]
            $all [$($rest)*]
        )
    };

    (
        @analyze $mode:ident ($in_ty:ty) ($err_ty:ty) $cur_ty:ty
        [($F:ident, $T:ident, $U:ident) $($pool:tt)*]
        [$($params:ident)*] [$($sbounds:tt)*] [$($abounds:tt)*]
        [$($ops_acc:ty),*] [$($st_acc:ty),*]
        $all:tt [[($($l:literal)?) $s:literal and_then_async($f:expr)] $($rest:tt)*]
    ) => {
        $crate::__xform_internal!(
            @analyze $mode ($in_ty) ($err_ty) $U
            [$($pool)*]
            [$($params)* $F $T $U]
            [$($sbounds)*]
            [
                $($abounds)*
                $F: ::core::ops::FnMut($cur_ty) -> $T + ::core::marker::Send,
                $T: ::core::future::Future<Output = ::core::result::Result<$U, __Err>> + ::core::marker::Send,
                $U: ::core::marker::Send,
            ]
            [$($ops_acc,)* $F]
            [$($st_acc),*]
            $all [$($rest)*]
        )
    };

    (
        @analyze $mode:ident ($in_ty:ty) ($err_ty:ty) $cur_ty:ty
        [($F:ident, $T:ident, $U:ident) $($pool:tt)*]
        [$($params:ident)*] [$($sbounds:tt)*] [$($abounds:tt)*]
        [$($ops_acc:ty),*] [$($st_acc:ty),*]
        $all:tt [[($($l:literal)?) $s:literal filter_map_async($f:expr)] $($rest:tt)*]
    ) => {
        $crate::__xform_internal!(
            @analyze $mode ($in_ty) ($err_ty) $U
            [$($pool)*]
            [$($params)* $F $T $U]
            [$($sbounds)*]
            [
                $($abounds)*
                $F: ::core::ops::FnMut($cur_ty) -> $T + ::core::marker::Send,
                $T: ::core::future::Future<Output = ::core::option::Option<$U>> + ::core::marker::Send,
                $U: ::core::marker::Send,
            ]
            [$($ops_acc,)* $F]
            [$($st_acc),*]
            $all [$($rest)*]
        )
    };

    (
        @analyze $mode:ident ($in_ty:ty) ($err_ty:ty) $cur_ty:ty
        [($F:ident, $T:ident, $U:ident) $($pool:tt)*]
        [$($params:ident)*] [$($sbounds:tt)*] [$($abounds:tt)*]
        [$($ops_acc:ty),*] [$($st_acc:ty),*]
        $all:tt [[($($l:literal)?) $s:literal try_filter_map_async($f:expr)] $($rest:tt)*]
    ) => {
        $crate::__xform_internal!(
            @analyze $mode ($in_ty) ($err_ty) $U
            [$($pool)*]
            [$($params)* $F $T $U]
            [$($sbounds)*]
            [
                $($abounds)*
                $F: ::core::ops::FnMut($cur_ty) -> $T + ::core::marker::Send,
                $T: ::core::future::Future<Output = ::core::result::Result<::core::option::Option<$U>, __Err>> + ::core::marker::Send,
                $U: ::core::marker::Send,
            ]
            [$($ops_acc,)* $F]
            [$($st_acc),*]
            $all [$($rest)*]
        )
    };

    // Pool exhaustion diagnostic
    (
        @analyze $mode:ident ($in_ty:ty) ($err_ty:ty) $cur_ty:ty
        []
        [$($params:ident)*] [$($sbounds:tt)*] [$($abounds:tt)*]
        [$($ops_acc:ty),*] [$($st_acc:ty),*]
        $all:tt [$next:tt $($rest:tt)*]
    ) => {
        ::core::compile_error!(
            "xform!: single macro block exceeded 64 closure stages; split sub-pipelines and compose them"
        )
    };

    // Terminal `@analyze`: emit struct + trait impls + bound constructor expression
    (
        @analyze sync_and_async ($in_ty:ty) ($err_ty:ty) $out_ty:ty
        [$($pool:tt)*]
        [$($params:ident)*] [$($sbounds:tt)*] [$($abounds:tt)*]
        [$($ops_acc:ty),*] [$($st_acc:ty),*]
        [$($stages:tt)*] []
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
            [$($ops_acc),*] [$($st_acc),*] [$($stages)*]
        );
        $crate::__xform_internal!(
            @emit_async_impl ($out_ty) [$($params)*] [$($abounds)*]
            [$($ops_acc),*] [$($st_acc),*] [$($stages)*]
        );

        let __builder = $crate::__xform_internal!(
            @build_chain ($crate::__private::FusedBuilder::<$in_ty, $in_ty, $err_ty, (), ()>::new())
            $($stages)*
        );
        $crate::__private::make_sync::<$in_ty, _, $err_ty, _, _, _>(__builder, __Xform::new)
    }};

    (
        @analyze async_only ($in_ty:ty) ($err_ty:ty) $out_ty:ty
        [$($pool:tt)*]
        [$($params:ident)*] [$($sbounds:tt)*] [$($abounds:tt)*]
        [$($ops_acc:ty),*] [$($st_acc:ty),*]
        [$($stages:tt)*] []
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
            @emit_async_impl ($out_ty) [$($params)*] [$($abounds)*]
            [$($ops_acc),*] [$($st_acc),*] [$($stages)*]
        );

        let __builder = $crate::__xform_internal!(
            @build_chain ($crate::__private::FusedBuilder::<$in_ty, $in_ty, $err_ty, (), ()>::new())
            $($stages)*
        );
        $crate::__private::make_async::<$in_ty, _, $err_ty, _, _, _>(__builder, __Xform::new)
    }};

    // =========================================================================
    // PASS 3: RIGHT-NESTED BALANCED TUPLE TYPE & SLOT HELPERS (`@ops_ty` / `@state_ty`)
    // =========================================================================
    (@nested_ty) => { () };
    (@nested_ty $head:ty $(, $tail:ty)*) => {
        ($head, $crate::__xform_internal!(@nested_ty $($tail),*))
    };

    (@slot $base:expr, []) => { $base.0 };
    (@slot $base:expr, [$head:tt $($tail:tt)*]) => {
        $crate::__xform_internal!(@slot $base.1, [$($tail)*])
    };

    // =========================================================================
    // PASS 4: `@build_chain` (Left-to-Right Method-Chained Witness Builder)
    // =========================================================================
    (@build_chain ($acc:expr)) => {
        $acc
    };
    (@build_chain ($acc:expr) [($($l:literal)?) $s:literal map($f:expr)] $($rest:tt)*) => {
        $crate::__xform_internal!(@build_chain ($acc.map($f)) $($rest)*)
    };
    (@build_chain ($acc:expr) [($($l:literal)?) $s:literal filter($f:expr)] $($rest:tt)*) => {
        $crate::__xform_internal!(@build_chain ($acc.filter($f)) $($rest)*)
    };
    (@build_chain ($acc:expr) [($($l:literal)?) $s:literal filter_map($f:expr)] $($rest:tt)*) => {
        $crate::__xform_internal!(@build_chain ($acc.filter_map($f)) $($rest)*)
    };
    (@build_chain ($acc:expr) [($($l:literal)?) $s:literal inspect($f:expr)] $($rest:tt)*) => {
        $crate::__xform_internal!(@build_chain ($acc.inspect($f)) $($rest)*)
    };
    (@build_chain ($acc:expr) [($($l:literal)?) $s:literal try_map($f:expr)] $($rest:tt)*) => {
        $crate::__xform_internal!(@build_chain ($acc.try_map($f)) $($rest)*)
    };
    (@build_chain ($acc:expr) [($($l:literal)?) $s:literal try_filter($f:expr)] $($rest:tt)*) => {
        $crate::__xform_internal!(@build_chain ($acc.try_filter($f)) $($rest)*)
    };
    (@build_chain ($acc:expr) [($($l:literal)?) $s:literal flat_map($f:expr)] $($rest:tt)*) => {
        $crate::__xform_internal!(@build_chain ($acc.flat_map($f)) $($rest)*)
    };
    (@build_chain ($acc:expr) [($($l:literal)?) $s:literal flatten()] $($rest:tt)*) => {
        $crate::__xform_internal!(@build_chain ($acc.flatten()) $($rest)*)
    };
    (@build_chain ($acc:expr) [($($l:literal)?) $s:literal map_async($f:expr)] $($rest:tt)*) => {
        $crate::__xform_internal!(@build_chain ($acc.map_async($f)) $($rest)*)
    };
    (@build_chain ($acc:expr) [($($l:literal)?) $s:literal and_then_async($f:expr)] $($rest:tt)*) => {
        $crate::__xform_internal!(@build_chain ($acc.and_then_async($f)) $($rest)*)
    };
    (@build_chain ($acc:expr) [($($l:literal)?) $s:literal filter_map_async($f:expr)] $($rest:tt)*) => {
        $crate::__xform_internal!(@build_chain ($acc.filter_map_async($f)) $($rest)*)
    };
    (@build_chain ($acc:expr) [($($l:literal)?) $s:literal try_filter_map_async($f:expr)] $($rest:tt)*) => {
        $crate::__xform_internal!(@build_chain ($acc.try_filter_map_async($f)) $($rest)*)
    };

    // =========================================================================
    // PASS 5A: `SyncTransducer` IMPL & FUSED SYNC / ITERATOR EMITTERS
    // =========================================================================
    (
        @emit_sync_impl ($out_ty:ty) [$($params:ident)*] [$($sbounds:tt)*]
        [$($ops_acc:ty),*] [$($st_acc:ty),*] [$($stages:tt)*]
    ) => {
        #[allow(clippy::all, clippy::pedantic, unused_mut)]
        impl<__In, __Err $(, $params)*> $crate::SyncTransducer<__In>
            for __Xform<
                __In,
                __Err,
                $crate::__xform_internal!(@nested_ty $($ops_acc),*),
                $crate::__xform_internal!(@nested_ty $($st_acc),*),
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
                '__item: {
                    $crate::__xform_internal!(
                        @emit_sync self, __val, '__item, __on_item, [], [], $($stages)*
                    );
                }
                ::core::result::Result::Ok($crate::StepFlow::Continue)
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
                ::core::result::Result::Ok($crate::StepFlow::Continue)
            }

            #[inline]
            fn into_iter_sync<__UpI>(
                mut self,
                upstream: __UpI,
            ) -> impl ::core::iter::Iterator<Item = ::core::result::Result<Self::Out, Self::Err>>
            where
                __UpI: ::core::iter::IntoIterator<Item = __In>,
            {
                let mut __upstream = ::core::iter::IntoIterator::into_iter(upstream);
                let mut __done = false;

                ::core::iter::from_fn(move || {
                    if __done {
                        return ::core::option::Option::None;
                    }
                    loop {
                        if let ::core::option::Option::Some(__res) = $crate::__xform_internal!(
                            @resume_iter self, __done, [], [], $($stages)*
                        ) {
                            return ::core::option::Option::Some(__res);
                        }
                        if __done {
                            return ::core::option::Option::None;
                        }
                        let ::core::option::Option::Some(__val) =
                            ::core::iter::Iterator::next(&mut __upstream)
                        else {
                            __done = true;
                            return ::core::option::Option::None;
                        };
                        if let ::core::option::Option::Some(__res) = $crate::__xform_internal!(
                            @step_iter self, __val, __done, [], [], $($stages)*
                        ) {
                            return ::core::option::Option::Some(__res);
                        }
                        if __done {
                            return ::core::option::Option::None;
                        }
                    }
                })
            }
        }
    };

    // `@emit_sync` stages
    (@emit_sync $self:ident, $val:ident, $lbl:lifetime, $sink:ident, [$($od:tt)*], [$($sd:tt)*],) => {
        if let ::core::ops::ControlFlow::Break(()) = ($sink)($val)? {
            return ::core::result::Result::Ok($crate::StepFlow::SinkClosed);
        }
    };
    (
        @emit_sync $self:ident, $val:ident, $lbl:lifetime, $sink:ident,
        [$($od:tt)*], [$($sd:tt)*], [($($l:literal)?) $s:literal map($f:expr)] $($rest:tt)*
    ) => {
        let $val = ($crate::__xform_internal!(@slot $self.0.ops, [$($od)*]))($val);
        $crate::__xform_internal!(@emit_sync $self, $val, $lbl, $sink, [$($od)* o], [$($sd)*], $($rest)*);
    };
    (
        @emit_sync $self:ident, $val:ident, $lbl:lifetime, $sink:ident,
        [$($od:tt)*], [$($sd:tt)*], [($($l:literal)?) $s:literal filter($f:expr)] $($rest:tt)*
    ) => {
        if !($crate::__xform_internal!(@slot $self.0.ops, [$($od)*]))(&$val) {
            break $lbl;
        }
        $crate::__xform_internal!(@emit_sync $self, $val, $lbl, $sink, [$($od)* o], [$($sd)*], $($rest)*);
    };
    (
        @emit_sync $self:ident, $val:ident, $lbl:lifetime, $sink:ident,
        [$($od:tt)*], [$($sd:tt)*], [($($l:literal)?) $s:literal filter_map($f:expr)] $($rest:tt)*
    ) => {
        let ::core::option::Option::Some($val) =
            ($crate::__xform_internal!(@slot $self.0.ops, [$($od)*]))($val)
        else {
            break $lbl;
        };
        $crate::__xform_internal!(@emit_sync $self, $val, $lbl, $sink, [$($od)* o], [$($sd)*], $($rest)*);
    };
    (
        @emit_sync $self:ident, $val:ident, $lbl:lifetime, $sink:ident,
        [$($od:tt)*], [$($sd:tt)*], [($($l:literal)?) $s:literal inspect($f:expr)] $($rest:tt)*
    ) => {
        ($crate::__xform_internal!(@slot $self.0.ops, [$($od)*]))(&$val);
        $crate::__xform_internal!(@emit_sync $self, $val, $lbl, $sink, [$($od)* o], [$($sd)*], $($rest)*);
    };
    (
        @emit_sync $self:ident, $val:ident, $lbl:lifetime, $sink:ident,
        [$($od:tt)*], [$($sd:tt)*], [($($l:literal)?) $s:literal try_map($f:expr)] $($rest:tt)*
    ) => {
        let $val = ($crate::__xform_internal!(@slot $self.0.ops, [$($od)*]))($val)?;
        $crate::__xform_internal!(@emit_sync $self, $val, $lbl, $sink, [$($od)* o], [$($sd)*], $($rest)*);
    };
    (
        @emit_sync $self:ident, $val:ident, $lbl:lifetime, $sink:ident,
        [$($od:tt)*], [$($sd:tt)*], [($($l:literal)?) $s:literal try_filter($f:expr)] $($rest:tt)*
    ) => {
        if !($crate::__xform_internal!(@slot $self.0.ops, [$($od)*]))(&$val)? {
            break $lbl;
        }
        $crate::__xform_internal!(@emit_sync $self, $val, $lbl, $sink, [$($od)* o], [$($sd)*], $($rest)*);
    };
    (
        @emit_sync $self:ident, $val:ident, $lbl:lifetime, $sink:ident,
        [$($od:tt)*], [$($sd:tt)*], [($($l:literal)?) $s:literal flat_map($f:expr)] $($rest:tt)*
    ) => {
        let __iter = ::core::iter::IntoIterator::into_iter(
            ($crate::__xform_internal!(@slot $self.0.ops, [$($od)*]))($val),
        );
        for __sub in __iter {
            '__sub_item: {
                let $val = __sub;
                $crate::__xform_internal!(
                    @emit_sync $self, $val, '__sub_item, $sink, [$($od)* o], [$($sd)* s], $($rest)*
                );
            }
        }
    };
    (
        @emit_sync $self:ident, $val:ident, $lbl:lifetime, $sink:ident,
        [$($od:tt)*], [$($sd:tt)*], [($($l:literal)?) $s:literal flatten()] $($rest:tt)*
    ) => {
        let __iter = ::core::iter::IntoIterator::into_iter($val);
        for __sub in __iter {
            '__sub_item: {
                let $val = __sub;
                $crate::__xform_internal!(
                    @emit_sync $self, $val, '__sub_item, $sink, [$($od)*], [$($sd)* s], $($rest)*
                );
            }
        }
    };

    // `@resume_iter` (drains active `flat_map` / `flatten` iterators depth-first)
    (@resume_iter $self:ident, $done:ident, [$($od:tt)*], [$($sd:tt)*],) => {
        ::core::option::Option::None
    };
    (
        @resume_iter $self:ident, $done:ident, [$($od:tt)*], [$($sd:tt)*],
        [($($l:literal)?) $s:literal flat_map($f:expr)] $($rest:tt)*
    ) => {{
        if let ::core::option::Option::Some(__res) = $crate::__xform_internal!(
            @resume_iter $self, $done, [$($od)* o], [$($sd)* s], $($rest)*
        ) {
            ::core::option::Option::Some(__res)
        } else {
            $crate::__xform_internal!(
                @drain_flat_slot $self, $done, [$($od)* o], [$($sd)*], $($rest)*
            )
        }
    }};
    (
        @resume_iter $self:ident, $done:ident, [$($od:tt)*], [$($sd:tt)*],
        [($($l:literal)?) $s:literal flatten()] $($rest:tt)*
    ) => {{
        if let ::core::option::Option::Some(__res) = $crate::__xform_internal!(
            @resume_iter $self, $done, [$($od)*], [$($sd)* s], $($rest)*
        ) {
            ::core::option::Option::Some(__res)
        } else {
            $crate::__xform_internal!(
                @drain_flat_slot $self, $done, [$($od)*], [$($sd)*], $($rest)*
            )
        }
    }};
    (
        @resume_iter $self:ident, $done:ident, [$($od:tt)*], [$($sd:tt)*],
        [($($l:literal)?) $s:literal $stateless_op:ident ($f:expr)] $($rest:tt)*
    ) => {
        $crate::__xform_internal!(@resume_iter $self, $done, [$($od)* o], [$($sd)*], $($rest)*)
    };

    // `@drain_flat_slot`: steps the active sub-iterator in `$sd` until one output item/error is ready or exhausted
    (@drain_flat_slot $self:ident, $done:ident, [$($od:tt)*], [$($sd:tt)*], $($rest:tt)*) => {{
        let mut __out = ::core::option::Option::None;
        while !$done {
            let __next_sub = match $crate::__xform_internal!(@slot $self.0.state, [$($sd)*]).as_mut() {
                ::core::option::Option::Some(__it) => ::core::iter::Iterator::next(__it),
                ::core::option::Option::None => break,
            };
            if let ::core::option::Option::Some(__sub_val) = __next_sub {
                if let ::core::option::Option::Some(__res) = $crate::__xform_internal!(
                    @step_iter $self, __sub_val, $done, [$($od)*], [$($sd)* s], $($rest)*
                ) {
                    __out = ::core::option::Option::Some(__res);
                    break;
                }
            } else {
                $crate::__xform_internal!(@slot $self.0.state, [$($sd)*]) = ::core::option::Option::None;
                break;
            }
        }
        __out
    }};

    // `@step_iter` stages
    (@step_iter $self:ident, $val:ident, $done:ident, [$($od:tt)*], [$($sd:tt)*],) => {
        ::core::option::Option::Some(::core::result::Result::Ok($val))
    };
    (
        @step_iter $self:ident, $val:ident, $done:ident,
        [$($od:tt)*], [$($sd:tt)*], [($($l:literal)?) $s:literal map($f:expr)] $($rest:tt)*
    ) => {{
        let $val = ($crate::__xform_internal!(@slot $self.0.ops, [$($od)*]))($val);
        $crate::__xform_internal!(@step_iter $self, $val, $done, [$($od)* o], [$($sd)*], $($rest)*)
    }};
    (
        @step_iter $self:ident, $val:ident, $done:ident,
        [$($od:tt)*], [$($sd:tt)*], [($($l:literal)?) $s:literal filter($f:expr)] $($rest:tt)*
    ) => {{
        if ($crate::__xform_internal!(@slot $self.0.ops, [$($od)*]))(&$val) {
            $crate::__xform_internal!(@step_iter $self, $val, $done, [$($od)* o], [$($sd)*], $($rest)*)
        } else {
            ::core::option::Option::None
        }
    }};
    (
        @step_iter $self:ident, $val:ident, $done:ident,
        [$($od:tt)*], [$($sd:tt)*], [($($l:literal)?) $s:literal filter_map($f:expr)] $($rest:tt)*
    ) => {{
        if let ::core::option::Option::Some($val) =
            ($crate::__xform_internal!(@slot $self.0.ops, [$($od)*]))($val)
        {
            $crate::__xform_internal!(@step_iter $self, $val, $done, [$($od)* o], [$($sd)*], $($rest)*)
        } else {
            ::core::option::Option::None
        }
    }};
    (
        @step_iter $self:ident, $val:ident, $done:ident,
        [$($od:tt)*], [$($sd:tt)*], [($($l:literal)?) $s:literal inspect($f:expr)] $($rest:tt)*
    ) => {{
        ($crate::__xform_internal!(@slot $self.0.ops, [$($od)*]))(&$val);
        $crate::__xform_internal!(@step_iter $self, $val, $done, [$($od)* o], [$($sd)*], $($rest)*)
    }};
    (
        @step_iter $self:ident, $val:ident, $done:ident,
        [$($od:tt)*], [$($sd:tt)*], [($($l:literal)?) $s:literal try_map($f:expr)] $($rest:tt)*
    ) => {{
        match ($crate::__xform_internal!(@slot $self.0.ops, [$($od)*]))($val) {
            ::core::result::Result::Ok($val) => {
                $crate::__xform_internal!(@step_iter $self, $val, $done, [$($od)* o], [$($sd)*], $($rest)*)
            }
            ::core::result::Result::Err(__err) => {
                $done = true;
                ::core::option::Option::Some(::core::result::Result::Err(__err))
            }
        }
    }};
    (
        @step_iter $self:ident, $val:ident, $done:ident,
        [$($od:tt)*], [$($sd:tt)*], [($($l:literal)?) $s:literal try_filter($f:expr)] $($rest:tt)*
    ) => {{
        match ($crate::__xform_internal!(@slot $self.0.ops, [$($od)*]))(&$val) {
            ::core::result::Result::Ok(true) => {
                $crate::__xform_internal!(@step_iter $self, $val, $done, [$($od)* o], [$($sd)*], $($rest)*)
            }
            ::core::result::Result::Ok(false) => ::core::option::Option::None,
            ::core::result::Result::Err(__err) => {
                $done = true;
                ::core::option::Option::Some(::core::result::Result::Err(__err))
            }
        }
    }};
    (
        @step_iter $self:ident, $val:ident, $done:ident,
        [$($od:tt)*], [$($sd:tt)*], [($($l:literal)?) $s:literal flat_map($f:expr)] $($rest:tt)*
    ) => {{
        let __sub_iter = ::core::iter::IntoIterator::into_iter(
            ($crate::__xform_internal!(@slot $self.0.ops, [$($od)*]))($val),
        );
        $crate::__xform_internal!(@slot $self.0.state, [$($sd)*]) =
            ::core::option::Option::Some(__sub_iter);
        $crate::__xform_internal!(
            @drain_flat_slot $self, $done, [$($od)* o], [$($sd)*], $($rest)*
        )
    }};
    (
        @step_iter $self:ident, $val:ident, $done:ident,
        [$($od:tt)*], [$($sd:tt)*], [($($l:literal)?) $s:literal flatten()] $($rest:tt)*
    ) => {{
        let __sub_iter = ::core::iter::IntoIterator::into_iter($val);
        $crate::__xform_internal!(@slot $self.0.state, [$($sd)*]) =
            ::core::option::Option::Some(__sub_iter);
        $crate::__xform_internal!(
            @drain_flat_slot $self, $done, [$($od)*], [$($sd)*], $($rest)*
        )
    }};

    // =========================================================================
    // PASS 5B: `AsyncTransducer` IMPL & FUSED ASYNC EMITTER
    // =========================================================================
    (
        @emit_async_impl ($out_ty:ty) [$($params:ident)*] [$($abounds:tt)*]
        [$($ops_acc:ty),*] [$($st_acc:ty),*] [$($stages:tt)*]
    ) => {
        #[allow(clippy::all, clippy::pedantic, unused_mut)]
        impl<__In, __Err $(, $params)*> $crate::AsyncTransducer<__In>
            for __Xform<
                __In,
                __Err,
                $crate::__xform_internal!(@nested_ty $($ops_acc),*),
                $crate::__xform_internal!(@nested_ty $($st_acc),*),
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
                    '__item: {
                        $crate::__xform_internal!(
                            @emit_async self, __val, '__item, __on_item, [], [], $($stages)*
                        );
                    }
                    ::core::result::Result::Ok($crate::StepFlow::Continue)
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
                    ::core::result::Result::Ok($crate::StepFlow::Continue)
                }
            }
        }
    };

    // `@emit_async` stages
    (@emit_async $self:ident, $val:ident, $lbl:lifetime, $sink:ident, [$($od:tt)*], [$($sd:tt)*],) => {
        let __sink_flow = {
            let __fut = ($sink)($val);
            __fut
        }.await?;
        if let ::core::ops::ControlFlow::Break(()) = __sink_flow {
            return ::core::result::Result::Ok($crate::StepFlow::SinkClosed);
        }
    };
    (
        @emit_async $self:ident, $val:ident, $lbl:lifetime, $sink:ident,
        [$($od:tt)*], [$($sd:tt)*], [($($l:literal)?) $s:literal map($f:expr)] $($rest:tt)*
    ) => {
        let $val = ($crate::__xform_internal!(@slot $self.0.ops, [$($od)*]))($val);
        $crate::__xform_internal!(@emit_async $self, $val, $lbl, $sink, [$($od)* o], [$($sd)*], $($rest)*);
    };
    (
        @emit_async $self:ident, $val:ident, $lbl:lifetime, $sink:ident,
        [$($od:tt)*], [$($sd:tt)*], [($($l:literal)?) $s:literal filter($f:expr)] $($rest:tt)*
    ) => {
        let __keep = ($crate::__xform_internal!(@slot $self.0.ops, [$($od)*]))(&$val);
        if !__keep {
            break $lbl;
        }
        $crate::__xform_internal!(@emit_async $self, $val, $lbl, $sink, [$($od)* o], [$($sd)*], $($rest)*);
    };
    (
        @emit_async $self:ident, $val:ident, $lbl:lifetime, $sink:ident,
        [$($od:tt)*], [$($sd:tt)*], [($($l:literal)?) $s:literal filter_map($f:expr)] $($rest:tt)*
    ) => {
        let __opt = ($crate::__xform_internal!(@slot $self.0.ops, [$($od)*]))($val);
        let ::core::option::Option::Some($val) = __opt else {
            break $lbl;
        };
        $crate::__xform_internal!(@emit_async $self, $val, $lbl, $sink, [$($od)* o], [$($sd)*], $($rest)*);
    };
    (
        @emit_async $self:ident, $val:ident, $lbl:lifetime, $sink:ident,
        [$($od:tt)*], [$($sd:tt)*], [($($l:literal)?) $s:literal inspect($f:expr)] $($rest:tt)*
    ) => {
        ($crate::__xform_internal!(@slot $self.0.ops, [$($od)*]))(&$val);
        $crate::__xform_internal!(@emit_async $self, $val, $lbl, $sink, [$($od)* o], [$($sd)*], $($rest)*);
    };
    (
        @emit_async $self:ident, $val:ident, $lbl:lifetime, $sink:ident,
        [$($od:tt)*], [$($sd:tt)*], [($($l:literal)?) $s:literal try_map($f:expr)] $($rest:tt)*
    ) => {
        let $val = ($crate::__xform_internal!(@slot $self.0.ops, [$($od)*]))($val)?;
        $crate::__xform_internal!(@emit_async $self, $val, $lbl, $sink, [$($od)* o], [$($sd)*], $($rest)*);
    };
    (
        @emit_async $self:ident, $val:ident, $lbl:lifetime, $sink:ident,
        [$($od:tt)*], [$($sd:tt)*], [($($l:literal)?) $s:literal try_filter($f:expr)] $($rest:tt)*
    ) => {
        let __keep = ($crate::__xform_internal!(@slot $self.0.ops, [$($od)*]))(&$val)?;
        if !__keep {
            break $lbl;
        }
        $crate::__xform_internal!(@emit_async $self, $val, $lbl, $sink, [$($od)* o], [$($sd)*], $($rest)*);
    };
    (
        @emit_async $self:ident, $val:ident, $lbl:lifetime, $sink:ident,
        [$($od:tt)*], [$($sd:tt)*], [($($l:literal)?) $s:literal flat_map($f:expr)] $($rest:tt)*
    ) => {
        let __iter = ::core::iter::IntoIterator::into_iter(
            ($crate::__xform_internal!(@slot $self.0.ops, [$($od)*]))($val),
        );
        for __sub in __iter {
            '__sub_item: {
                let $val = __sub;
                $crate::__xform_internal!(
                    @emit_async $self, $val, '__sub_item, $sink, [$($od)* o], [$($sd)* s], $($rest)*
                );
            }
        }
    };
    (
        @emit_async $self:ident, $val:ident, $lbl:lifetime, $sink:ident,
        [$($od:tt)*], [$($sd:tt)*], [($($l:literal)?) $s:literal flatten()] $($rest:tt)*
    ) => {
        let __iter = ::core::iter::IntoIterator::into_iter($val);
        for __sub in __iter {
            '__sub_item: {
                let $val = __sub;
                $crate::__xform_internal!(
                    @emit_async $self, $val, '__sub_item, $sink, [$($od)*], [$($sd)* s], $($rest)*
                );
            }
        }
    };
    (
        @emit_async $self:ident, $val:ident, $lbl:lifetime, $sink:ident,
        [$($od:tt)*], [$($sd:tt)*], [($($l:literal)?) $s:literal map_async($f:expr)] $($rest:tt)*
    ) => {
        let $val = {
            let __fut = ($crate::__xform_internal!(@slot $self.0.ops, [$($od)*]))($val);
            __fut
        }.await;
        $crate::__xform_internal!(@emit_async $self, $val, $lbl, $sink, [$($od)* o], [$($sd)*], $($rest)*);
    };
    (
        @emit_async $self:ident, $val:ident, $lbl:lifetime, $sink:ident,
        [$($od:tt)*], [$($sd:tt)*], [($($l:literal)?) $s:literal and_then_async($f:expr)] $($rest:tt)*
    ) => {
        let $val = {
            let __fut = ($crate::__xform_internal!(@slot $self.0.ops, [$($od)*]))($val);
            __fut
        }.await?;
        $crate::__xform_internal!(@emit_async $self, $val, $lbl, $sink, [$($od)* o], [$($sd)*], $($rest)*);
    };
    (
        @emit_async $self:ident, $val:ident, $lbl:lifetime, $sink:ident,
        [$($od:tt)*], [$($sd:tt)*], [($($l:literal)?) $s:literal filter_map_async($f:expr)] $($rest:tt)*
    ) => {
        let __opt = {
            let __fut = ($crate::__xform_internal!(@slot $self.0.ops, [$($od)*]))($val);
            __fut
        }.await;
        let ::core::option::Option::Some($val) = __opt else {
            break $lbl;
        };
        $crate::__xform_internal!(@emit_async $self, $val, $lbl, $sink, [$($od)* o], [$($sd)*], $($rest)*);
    };
    (
        @emit_async $self:ident, $val:ident, $lbl:lifetime, $sink:ident,
        [$($od:tt)*], [$($sd:tt)*], [($($l:literal)?) $s:literal try_filter_map_async($f:expr)] $($rest:tt)*
    ) => {
        let __opt = {
            let __fut = ($crate::__xform_internal!(@slot $self.0.ops, [$($od)*]))($val);
            __fut
        }.await?;
        let ::core::option::Option::Some($val) = __opt else {
            break $lbl;
        };
        $crate::__xform_internal!(@emit_async $self, $val, $lbl, $sink, [$($od)* o], [$($sd)*], $($rest)*);
    };
}
