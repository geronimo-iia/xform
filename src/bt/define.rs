//! `define_btree!` public macro for reusable named Behavior Tree factories and nominal structs.

/// Defines a reusable named Behavior Tree factory function (`pub fn` / `pub async fn`) or nominal
/// wrapper type (`pub struct` / `pub async struct`) implementing [`SyncTransducer`](crate::SyncTransducer),
/// [`AsyncTransducer`](crate::AsyncTransducer), and [`Describe`](crate::Describe).
///
/// # Examples
///
/// ```
/// use xform::bt::{BtStatus, Tick};
/// use xform::{SyncTransducer, define_btree};
///
/// #[derive(Debug, PartialEq, Eq)]
/// struct Robot { battery: u8, armed: bool }
///
/// define_btree! {
///     pub fn arm_if_charged(min_battery: u8): Robot {
///         ["root"] sequence [
///             ["check"] condition(move |r| r.battery >= min_battery),
///             ["arm"]   action(|r| { r.armed = true; BtStatus::Success }),
///         ]
///     }
/// }
///
/// let out = arm_if_charged(20)
///     .collect_sync([Robot { battery: 50, armed: false }])
///     .unwrap();
/// assert_eq!(out, vec![Tick::ok(Robot { battery: 50, armed: true })]);
/// ```
#[macro_export]
macro_rules! define_btree {
    // 1a. `fn` factory with fallible `Err`
    (
        $(#[$meta:meta])*
        $vis:vis fn $name:ident ( $($arg:ident : $arg_ty:ty),* $(,)? )
            : $bb_ty:ty , $err_ty:ty
        { $($body:tt)* }
    ) => {
        $crate::__bt_frontend! {
            @entry (define_fn [$(#[$meta])*] ($vis) $name ( $($arg : $arg_ty),* ) ($bb_ty) ($err_ty) { $($body)* })
            (($bb_ty), ($err_ty)) sync_and_async $($body)*
        }
    };

    // 1b. `fn` factory with infallible `Err = Infallible`
    (
        $(#[$meta:meta])*
        $vis:vis fn $name:ident ( $($arg:ident : $arg_ty:ty),* $(,)? )
            : $bb_ty:ty
        { $($body:tt)* }
    ) => {
        $crate::__bt_frontend! {
            @entry (define_fn [$(#[$meta])*] ($vis) $name ( $($arg : $arg_ty),* ) ($bb_ty) (::core::convert::Infallible) { $($body)* })
            (($bb_ty), (::core::convert::Infallible)) sync_and_async $($body)*
        }
    };

    // 2a. Explicit `async fn` factory with fallible `Err`
    (
        $(#[$meta:meta])*
        $vis:vis async fn $name:ident ( $($arg:ident : $arg_ty:ty),* $(,)? )
            : $bb_ty:ty , $err_ty:ty
        { $($body:tt)* }
    ) => {
        $crate::__bt_define! {
            @fn_emit async_only
            [$(#[$meta])*] ($vis) $name ( $($arg : $arg_ty),* ) ($bb_ty) ($err_ty) { $($body)* }
        }
    };

    // 2b. Explicit `async fn` factory with infallible `Err = Infallible`
    (
        $(#[$meta:meta])*
        $vis:vis async fn $name:ident ( $($arg:ident : $arg_ty:ty),* $(,)? )
            : $bb_ty:ty
        { $($body:tt)* }
    ) => {
        $crate::__bt_define! {
            @fn_emit async_only
            [$(#[$meta])*] ($vis) $name ( $($arg : $arg_ty),* ) ($bb_ty) (::core::convert::Infallible) { $($body)* }
        }
    };

    // 3a. Nominal `struct Name(args...): Bb, Err`
    (
        $(#[$meta:meta])*
        $vis:vis struct $name:ident ( $($arg:ident : $arg_ty:ty),* $(,)? )
            : $bb_ty:ty , $err_ty:ty
        { $($body:tt)* }
    ) => {
        $crate::__bt_frontend! {
            @entry (define_struct [$(#[$meta])*] ($vis) $name ( $($arg : $arg_ty),* ) ($bb_ty) ($err_ty) { $($body)* })
            (($bb_ty), ($err_ty)) sync_and_async $($body)*
        }
    };

    // 3b. Nominal `struct Name(args...): Bb`
    (
        $(#[$meta:meta])*
        $vis:vis struct $name:ident ( $($arg:ident : $arg_ty:ty),* $(,)? )
            : $bb_ty:ty
        { $($body:tt)* }
    ) => {
        $crate::__bt_frontend! {
            @entry (define_struct [$(#[$meta])*] ($vis) $name ( $($arg : $arg_ty),* ) ($bb_ty) (::core::convert::Infallible) { $($body)* })
            (($bb_ty), (::core::convert::Infallible)) sync_and_async $($body)*
        }
    };

    // 3c. Zero-arg nominal `struct Name: Bb, Err`
    (
        $(#[$meta:meta])*
        $vis:vis struct $name:ident : $bb_ty:ty , $err_ty:ty
        { $($body:tt)* }
    ) => {
        $crate::__bt_frontend! {
            @entry (define_struct [$(#[$meta])*] ($vis) $name () ($bb_ty) ($err_ty) { $($body)* })
            (($bb_ty), ($err_ty)) sync_and_async $($body)*
        }
    };

    // 3d. Zero-arg nominal `struct Name: Bb`
    (
        $(#[$meta:meta])*
        $vis:vis struct $name:ident : $bb_ty:ty
        { $($body:tt)* }
    ) => {
        $crate::__bt_frontend! {
            @entry (define_struct [$(#[$meta])*] ($vis) $name () ($bb_ty) (::core::convert::Infallible) { $($body)* })
            (($bb_ty), (::core::convert::Infallible)) sync_and_async $($body)*
        }
    };

    // 3e. Explicit `async struct Name(args...): Bb, Err`
    (
        $(#[$meta:meta])*
        $vis:vis async struct $name:ident ( $($arg:ident : $arg_ty:ty),* $(,)? )
            : $bb_ty:ty , $err_ty:ty
        { $($body:tt)* }
    ) => {
        $crate::__bt_define! {
            @struct_emit async_only
            [$(#[$meta])*] ($vis) $name ( $($arg : $arg_ty),* ) ($bb_ty) ($err_ty) { $($body)* }
        }
    };

    // 3f. Explicit `async struct Name(args...): Bb`
    (
        $(#[$meta:meta])*
        $vis:vis async struct $name:ident ( $($arg:ident : $arg_ty:ty),* $(,)? )
            : $bb_ty:ty
        { $($body:tt)* }
    ) => {
        $crate::__bt_define! {
            @struct_emit async_only
            [$(#[$meta])*] ($vis) $name ( $($arg : $arg_ty),* ) ($bb_ty) (::core::convert::Infallible) { $($body)* }
        }
    };

    // 3g. Zero-arg explicit `async struct Name: Bb, Err`
    (
        $(#[$meta:meta])*
        $vis:vis async struct $name:ident : $bb_ty:ty , $err_ty:ty
        { $($body:tt)* }
    ) => {
        $crate::__bt_define! {
            @struct_emit async_only
            [$(#[$meta])*] ($vis) $name () ($bb_ty) ($err_ty) { $($body)* }
        }
    };

    // 3h. Zero-arg explicit `async struct Name: Bb`
    (
        $(#[$meta:meta])*
        $vis:vis async struct $name:ident : $bb_ty:ty
        { $($body:tt)* }
    ) => {
        $crate::__bt_define! {
            @struct_emit async_only
            [$(#[$meta])*] ($vis) $name () ($bb_ty) (::core::convert::Infallible) { $($body)* }
        }
    };
}

/// Internal item emitters for [`define_btree!`], reusing `__xform_define!` wrapper forwarders.
#[doc(hidden)]
#[macro_export]
macro_rules! __bt_define {
    (@fn_emit sync_and_async
        [$(#[$meta:meta])*] ($vis:vis) $name:ident ( $($arg:ident : $arg_ty:ty),* )
        ($bb_ty:ty) ($err_ty:ty) { $($body:tt)* }
    ) => {
        $(#[$meta])*
        #[must_use]
        $vis fn $name($($arg: $arg_ty),*) -> impl $crate::SyncTransducer<$bb_ty, Out = $crate::bt::Tick<$bb_ty>, Err = $err_ty>
            + $crate::AsyncTransducer<$bb_ty, Out = $crate::bt::Tick<$bb_ty>, Err = $err_ty>
            + $crate::Describe
        {
            #[derive(::core::fmt::Debug, ::core::clone::Clone, ::core::marker::Copy)]
            struct __Named<__T>(__T);

            $crate::__xform_define! { @impl_wrapper_sync __Named, ($bb_ty), ($crate::bt::Tick<$bb_ty>), ($err_ty) }
            $crate::__xform_define! { @impl_wrapper_async __Named, ($bb_ty), ($crate::bt::Tick<$bb_ty>), ($err_ty) }
            $crate::__xform_define! { @impl_wrapper_describe __Named, $name }

            __Named($crate::bt!($bb_ty, $err_ty { $($body)* }))
        }
    };

    (@fn_emit async_only
        [$(#[$meta:meta])*] ($vis:vis) $name:ident ( $($arg:ident : $arg_ty:ty),* )
        ($bb_ty:ty) ($err_ty:ty) { $($body:tt)* }
    ) => {
        $(#[$meta])*
        #[must_use]
        $vis fn $name($($arg: $arg_ty),*) -> impl $crate::AsyncTransducer<$bb_ty, Out = $crate::bt::Tick<$bb_ty>, Err = $err_ty>
            + $crate::Describe
        {
            #[derive(::core::fmt::Debug, ::core::clone::Clone, ::core::marker::Copy)]
            struct __Named<__T>(__T);

            $crate::__xform_define! { @impl_wrapper_async __Named, ($bb_ty), ($crate::bt::Tick<$bb_ty>), ($err_ty) }
            $crate::__xform_define! { @impl_wrapper_describe __Named, $name }

            __Named($crate::__bt_internal!(@entry_async ($bb_ty), ($err_ty), $($body)*))
        }
    };

    (@struct_emit sync_and_async
        [$(#[$meta:meta])*] ($vis:vis) $name:ident ( $($arg:ident : $arg_ty:ty),* )
        ($bb_ty:ty) ($err_ty:ty) { $($body:tt)* }
    ) => {
        $(#[$meta])*
        #[derive(::core::fmt::Debug, ::core::clone::Clone, ::core::marker::Copy)]
        $vis struct $name<__T = ()>(__T);

        impl $name<()> {
            /// Constructs a new fused Behavior Tree transducer instance.
            #[must_use]
            $vis fn new($($arg: $arg_ty),*) -> $name<
                impl $crate::SyncTransducer<$bb_ty, Out = $crate::bt::Tick<$bb_ty>, Err = $err_ty>
                    + $crate::AsyncTransducer<$bb_ty, Out = $crate::bt::Tick<$bb_ty>, Err = $err_ty>
                    + $crate::Describe,
            > {
                $name($crate::bt!($bb_ty, $err_ty { $($body)* }))
            }
        }

        $crate::__xform_define! { @impl_wrapper_sync $name, ($bb_ty), ($crate::bt::Tick<$bb_ty>), ($err_ty) }
        $crate::__xform_define! { @impl_wrapper_async $name, ($bb_ty), ($crate::bt::Tick<$bb_ty>), ($err_ty) }
        $crate::__xform_define! { @impl_wrapper_describe $name, $name }
    };

    (@struct_emit async_only
        [$(#[$meta:meta])*] ($vis:vis) $name:ident ( $($arg:ident : $arg_ty:ty),* )
        ($bb_ty:ty) ($err_ty:ty) { $($body:tt)* }
    ) => {
        $(#[$meta])*
        #[derive(::core::fmt::Debug, ::core::clone::Clone, ::core::marker::Copy)]
        $vis struct $name<__T = ()>(__T);

        impl $name<()> {
            /// Constructs a new fused async Behavior Tree transducer instance.
            #[must_use]
            $vis fn new($($arg: $arg_ty),*) -> $name<
                impl $crate::AsyncTransducer<$bb_ty, Out = $crate::bt::Tick<$bb_ty>, Err = $err_ty>
                    + $crate::Describe,
            > {
                $name($crate::__bt_internal!(@entry_async ($bb_ty), ($err_ty), $($body)*))
            }
        }

        $crate::__xform_define! { @impl_wrapper_async $name, ($bb_ty), ($crate::bt::Tick<$bb_ty>), ($err_ty) }
        $crate::__xform_define! { @impl_wrapper_describe $name, $name }
    };
}
