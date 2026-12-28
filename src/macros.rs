//! Multi-pass compile-time loop-fusing macro compiler (`xform!` and `define_transducer!`).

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

    (@entry_async ($in_ty:ty), ($err_ty:ty), $($body:tt)*) => {
        $crate::__xform_internal!(@normalize xform_expr_async (($in_ty), ($err_ty)) [] $($body)*)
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
    (@normalize xform_expr_async $ctx:tt [$($stages:tt)*]) => {
        $crate::__xform_internal! { @route_mode async_only xform_expr $ctx [$($stages)*] }
    };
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
    (@normalize_one $target:tt $ctx:tt [$($acc:tt)*] ($($lbl:literal)?) map($f:expr $(,)?) [$($rest:tt)*]) => {
        $crate::__xform_internal! { @normalize $target $ctx [$($acc)* [($($lbl)?) "map" map($f)]] $($rest)* }
    };
    (@normalize_one $target:tt $ctx:tt [$($acc:tt)*] ($($lbl:literal)?) filter($f:expr $(,)?) [$($rest:tt)*]) => {
        $crate::__xform_internal! { @normalize $target $ctx [$($acc)* [($($lbl)?) "filter" filter($f)]] $($rest)* }
    };
    (@normalize_one $target:tt $ctx:tt [$($acc:tt)*] ($($lbl:literal)?) filter_map($f:expr $(,)?) [$($rest:tt)*]) => {
        $crate::__xform_internal! { @normalize $target $ctx [$($acc)* [($($lbl)?) "filter_map" filter_map($f)]] $($rest)* }
    };
    (@normalize_one $target:tt $ctx:tt [$($acc:tt)*] ($($lbl:literal)?) inspect($f:expr $(,)?) [$($rest:tt)*]) => {
        $crate::__xform_internal! { @normalize $target $ctx [$($acc)* [($($lbl)?) "inspect" inspect($f)]] $($rest)* }
    };
    (@normalize_one $target:tt $ctx:tt [$($acc:tt)*] ($($lbl:literal)?) tap($f:expr $(,)?) [$($rest:tt)*]) => {
        $crate::__xform_internal! { @normalize $target $ctx [$($acc)* [($($lbl)?) "tap" inspect($f)]] $($rest)* }
    };
    (@normalize_one $target:tt $ctx:tt [$($acc:tt)*] ($($lbl:literal)?) try_map($f:expr $(,)?) [$($rest:tt)*]) => {
        $crate::__xform_internal! { @normalize $target $ctx [$($acc)* [($($lbl)?) "try_map" try_map($f)]] $($rest)* }
    };
    (@normalize_one $target:tt $ctx:tt [$($acc:tt)*] ($($lbl:literal)?) and_then($f:expr $(,)?) [$($rest:tt)*]) => {
        $crate::__xform_internal! { @normalize $target $ctx [$($acc)* [($($lbl)?) "and_then" try_map($f)]] $($rest)* }
    };
    (@normalize_one $target:tt $ctx:tt [$($acc:tt)*] ($($lbl:literal)?) try_filter($f:expr $(,)?) [$($rest:tt)*]) => {
        $crate::__xform_internal! { @normalize $target $ctx [$($acc)* [($($lbl)?) "try_filter" try_filter($f)]] $($rest)* }
    };
    (@normalize_one $target:tt $ctx:tt [$($acc:tt)*] ($($lbl:literal)?) flat_map($f:expr $(,)?) [$($rest:tt)*]) => {
        $crate::__xform_internal! { @normalize $target $ctx [$($acc)* [($($lbl)?) "flat_map" flat_map($f)]] $($rest)* }
    };
    (@normalize_one $target:tt $ctx:tt [$($acc:tt)*] ($($lbl:literal)?) flatten() [$($rest:tt)*]) => {
        $crate::__xform_internal! { @normalize $target $ctx [$($acc)* [($($lbl)?) "flatten" flatten()]] $($rest)* }
    };
    (@normalize_one $target:tt $ctx:tt [$($acc:tt)*] ($($lbl:literal)?) take($n:expr $(,)?) [$($rest:tt)*]) => {
        $crate::__xform_internal! { @normalize $target $ctx [$($acc)* [($($lbl)?) "take" take($n)]] $($rest)* }
    };
    (@normalize_one $target:tt $ctx:tt [$($acc:tt)*] ($($lbl:literal)?) skip($n:expr $(,)?) [$($rest:tt)*]) => {
        $crate::__xform_internal! { @normalize $target $ctx [$($acc)* [($($lbl)?) "skip" skip($n)]] $($rest)* }
    };
    (@normalize_one $target:tt $ctx:tt [$($acc:tt)*] ($($lbl:literal)?) take_while($f:expr $(,)?) [$($rest:tt)*]) => {
        $crate::__xform_internal! { @normalize $target $ctx [$($acc)* [($($lbl)?) "take_while" take_while($f)]] $($rest)* }
    };
    (@normalize_one $target:tt $ctx:tt [$($acc:tt)*] ($($lbl:literal)?) skip_while($f:expr $(,)?) [$($rest:tt)*]) => {
        $crate::__xform_internal! { @normalize $target $ctx [$($acc)* [($($lbl)?) "skip_while" skip_while($f)]] $($rest)* }
    };
    (@normalize_one $target:tt $ctx:tt [$($acc:tt)*] ($($lbl:literal)?) enumerate() [$($rest:tt)*]) => {
        $crate::__xform_internal! { @normalize $target $ctx [$($acc)* [($($lbl)?) "enumerate" enumerate()]] $($rest)* }
    };
    (@normalize_one $target:tt $ctx:tt [$($acc:tt)*] ($($lbl:literal)?) dedup() [$($rest:tt)*]) => {
        $crate::__xform_internal! { @normalize $target $ctx [$($acc)* [($($lbl)?) "dedup" dedup()]] $($rest)* }
    };
    (@normalize_one $target:tt $ctx:tt [$($acc:tt)*] ($($lbl:literal)?) scan($init:expr, $f:expr $(,)?) [$($rest:tt)*]) => {
        $crate::__xform_internal! { @normalize $target $ctx [$($acc)* [($($lbl)?) "scan" scan($init, $f)]] $($rest)* }
    };
    (@normalize_one $target:tt $ctx:tt [$($acc:tt)*] ($($lbl:literal)?) reduce($init:expr, $f:expr $(,)?) [$($rest:tt)*]) => {
        $crate::__xform_internal! { @normalize $target $ctx [$($acc)* [($($lbl)?) "reduce" reduce($init, $f)]] $($rest)* }
    };
    (@normalize_one $target:tt $ctx:tt [$($acc:tt)*] ($($lbl:literal)?) fold($init:expr, $f:expr $(,)?) [$($rest:tt)*]) => {
        $crate::__xform_internal! { @normalize $target $ctx [$($acc)* [($($lbl)?) "fold" reduce($init, $f)]] $($rest)* }
    };
    (@normalize_one $target:tt $ctx:tt [$($acc:tt)*] ($($lbl:literal)?) chunk($n:expr $(,)?) [$($rest:tt)*]) => {
        $crate::__xform_internal! { @normalize $target $ctx [$($acc)* [($($lbl)?) "chunk" chunk($n)]] $($rest)* }
    };
    (@normalize_one $target:tt $ctx:tt [$($acc:tt)*] ($($lbl:literal)?) batch($n:expr $(,)?) [$($rest:tt)*]) => {
        $crate::__xform_internal! { @normalize $target $ctx [$($acc)* [($($lbl)?) "batch" batch($n)]] $($rest)* }
    };
    (@normalize_one $target:tt $ctx:tt [$($acc:tt)*] ($($lbl:literal)?) chunk_timeout($n:expr, $dur:expr $(,)?) [$($rest:tt)*]) => {
        $crate::__xform_internal! { @normalize $target $ctx [$($acc)* [($($lbl)?) "chunk_timeout" chunk_timeout($n, $dur)]] $($rest)* }
    };
    (@normalize_one $target:tt $ctx:tt [$($acc:tt)*] ($($lbl:literal)?) pipe($sub:expr $(,)?) [$($rest:tt)*]) => {
        $crate::__xform_internal! { @normalize $target $ctx [$($acc)* [($($lbl)?) "pipe" pipe($sub)]] $($rest)* }
    };
    (@normalize_one $target:tt $ctx:tt [$($acc:tt)*] ($($lbl:literal)?) pipe_async($sub:expr $(,)?) [$($rest:tt)*]) => {
        $crate::__xform_internal! { @normalize $target $ctx [$($acc)* [($($lbl)?) "pipe_async" pipe_async($sub)]] $($rest)* }
    };
    (@normalize_one $target:tt $ctx:tt [$($acc:tt)*] ($($lbl:literal)?) map_async($f:expr $(,)?) [$($rest:tt)*]) => {
        $crate::__xform_internal! { @normalize $target $ctx [$($acc)* [($($lbl)?) "map_async" map_async($f)]] $($rest)* }
    };
    (@normalize_one $target:tt $ctx:tt [$($acc:tt)*] ($($lbl:literal)?) and_then_async($f:expr $(,)?) [$($rest:tt)*]) => {
        $crate::__xform_internal! { @normalize $target $ctx [$($acc)* [($($lbl)?) "and_then_async" and_then_async($f)]] $($rest)* }
    };
    (@normalize_one $target:tt $ctx:tt [$($acc:tt)*] ($($lbl:literal)?) filter_map_async($f:expr $(,)?) [$($rest:tt)*]) => {
        $crate::__xform_internal! { @normalize $target $ctx [$($acc)* [($($lbl)?) "filter_map_async" filter_map_async($f)]] $($rest)* }
    };
    (@normalize_one $target:tt $ctx:tt [$($acc:tt)*] ($($lbl:literal)?) try_filter_map_async($f:expr $(,)?) [$($rest:tt)*]) => {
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
    (@dispatch_mode $target:tt $ctx:tt $all:tt [[($($l:literal)?) $s:literal pipe_async($sub:expr)] $($rest:tt)*]) => {
        $crate::__xform_internal! { @route_mode async_only $target $ctx $all }
    };
    (@dispatch_mode $target:tt $ctx:tt $all:tt [[($($l:literal)?) $s:literal chunk_timeout($n:expr, $dur:expr)] $($rest:tt)*]) => {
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
            @split_pipes $mode (root ($in_ty) ($err_ty)) [] [$($stages)*]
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
    // PASS 1B: `@split_pipes` (Zero-overhead splicing of `pipe(sub)` segments)
    // =========================================================================
    // 1a. `pipe(sub)` at the start of a `sync_and_async` pipeline
    (
        @split_pipes sync_and_async (root ($in_ty:ty) ($err_ty:ty)) []
        [[($($l:literal)?) $s:literal pipe($sub:expr)] $($rest:tt)*]
    ) => {
        $crate::__xform_internal!(
            @split_pipes sync_and_async
            (prev ($in_ty) ($err_ty) (
                $crate::__private::bind_piped_sync::<$in_ty, $err_ty, _>(
                    $sub,
                    $s,
                    $crate::__xform_internal!(@opt_label ($($l)?)),
                )
            ))
            []
            [$($rest)*]
        )
    };

    // 1b. `pipe(sub)` / `pipe_async(sub)` at the start of an `async_only` pipeline
    (
        @split_pipes async_only (root ($in_ty:ty) ($err_ty:ty)) []
        [[($($l:literal)?) $s:literal pipe($sub:expr)] $($rest:tt)*]
    ) => {
        $crate::__xform_internal!(
            @split_pipes async_only
            (prev ($in_ty) ($err_ty) (
                $crate::__private::bind_piped_async::<$in_ty, $err_ty, _>(
                    $sub,
                    $s,
                    $crate::__xform_internal!(@opt_label ($($l)?)),
                )
            ))
            []
            [$($rest)*]
        )
    };
    (
        @split_pipes async_only (root ($in_ty:ty) ($err_ty:ty)) []
        [[($($l:literal)?) $s:literal pipe_async($sub:expr)] $($rest:tt)*]
    ) => {
        $crate::__xform_internal!(
            @split_pipes async_only
            (prev ($in_ty) ($err_ty) (
                $crate::__private::bind_piped_async::<$in_ty, $err_ty, _>(
                    $sub,
                    $s,
                    $crate::__xform_internal!(@opt_label ($($l)?)),
                )
            ))
            []
            [$($rest)*]
        )
    };

    // 2a. `pipe(sub)` after fused head segment in `sync_and_async`
    (
        @split_pipes sync_and_async (root ($in_ty:ty) ($err_ty:ty)) [$($seg:tt)+]
        [[($($l:literal)?) $s:literal pipe($sub:expr)] $($rest:tt)*]
    ) => {
        $crate::__xform_internal!(
            @split_pipes sync_and_async
            (prev ($in_ty) ($err_ty) (
                $crate::__private::chain_sub_sync::<$in_ty, $err_ty, _, _>(
                    $crate::__xform_internal!(@pool_entry sync_and_async (type_in ($in_ty) ($err_ty)) [$($seg)+]),
                    $sub,
                    $s,
                    $crate::__xform_internal!(@opt_label ($($l)?)),
                )
            ))
            []
            [$($rest)*]
        )
    };

    // 2b. `pipe(sub)` / `pipe_async(sub)` after fused head segment in `async_only`
    (
        @split_pipes async_only (root ($in_ty:ty) ($err_ty:ty)) [$($seg:tt)+]
        [[($($l:literal)?) $s:literal pipe($sub:expr)] $($rest:tt)*]
    ) => {
        $crate::__xform_internal!(
            @split_pipes async_only
            (prev ($in_ty) ($err_ty) (
                $crate::__private::chain_sub_async::<$in_ty, $err_ty, _, _>(
                    $crate::__xform_internal!(@pool_entry async_only (type_in ($in_ty) ($err_ty)) [$($seg)+]),
                    $sub,
                    $s,
                    $crate::__xform_internal!(@opt_label ($($l)?)),
                )
            ))
            []
            [$($rest)*]
        )
    };
    (
        @split_pipes async_only (root ($in_ty:ty) ($err_ty:ty)) [$($seg:tt)+]
        [[($($l:literal)?) $s:literal pipe_async($sub:expr)] $($rest:tt)*]
    ) => {
        $crate::__xform_internal!(
            @split_pipes async_only
            (prev ($in_ty) ($err_ty) (
                $crate::__private::chain_sub_async::<$in_ty, $err_ty, _, _>(
                    $crate::__xform_internal!(@pool_entry async_only (type_in ($in_ty) ($err_ty)) [$($seg)+]),
                    $sub,
                    $s,
                    $crate::__xform_internal!(@opt_label ($($l)?)),
                )
            ))
            []
            [$($rest)*]
        )
    };

    // 3a. Back-to-back `pipe(sub)` in `sync_and_async`
    (
        @split_pipes sync_and_async (prev ($in_ty:ty) ($err_ty:ty) ($prev_expr:expr)) []
        [[($($l:literal)?) $s:literal pipe($sub:expr)] $($rest:tt)*]
    ) => {
        $crate::__xform_internal!(
            @split_pipes sync_and_async
            (prev ($in_ty) ($err_ty) (
                $crate::__private::chain_sub_sync::<$in_ty, $err_ty, _, _>(
                    $prev_expr,
                    $sub,
                    $s,
                    $crate::__xform_internal!(@opt_label ($($l)?)),
                )
            ))
            []
            [$($rest)*]
        )
    };

    // 3b. Back-to-back `pipe(sub)` / `pipe_async(sub)` in `async_only`
    (
        @split_pipes async_only (prev ($in_ty:ty) ($err_ty:ty) ($prev_expr:expr)) []
        [[($($l:literal)?) $s:literal pipe($sub:expr)] $($rest:tt)*]
    ) => {
        $crate::__xform_internal!(
            @split_pipes async_only
            (prev ($in_ty) ($err_ty) (
                $crate::__private::chain_sub_async::<$in_ty, $err_ty, _, _>(
                    $prev_expr,
                    $sub,
                    $s,
                    $crate::__xform_internal!(@opt_label ($($l)?)),
                )
            ))
            []
            [$($rest)*]
        )
    };
    (
        @split_pipes async_only (prev ($in_ty:ty) ($err_ty:ty) ($prev_expr:expr)) []
        [[($($l:literal)?) $s:literal pipe_async($sub:expr)] $($rest:tt)*]
    ) => {
        $crate::__xform_internal!(
            @split_pipes async_only
            (prev ($in_ty) ($err_ty) (
                $crate::__private::chain_sub_async::<$in_ty, $err_ty, _, _>(
                    $prev_expr,
                    $sub,
                    $s,
                    $crate::__xform_internal!(@opt_label ($($l)?)),
                )
            ))
            []
            [$($rest)*]
        )
    };

    // 4a. `pipe(sub)` after an intermediate fused segment in `sync_and_async`
    (
        @split_pipes sync_and_async (prev ($in_ty:ty) ($err_ty:ty) ($prev_expr:expr)) [$($seg:tt)+]
        [[($($l:literal)?) $s:literal pipe($sub:expr)] $($rest:tt)*]
    ) => {
        $crate::__xform_internal!(
            @split_pipes sync_and_async
            (prev ($in_ty) ($err_ty) (
                $crate::__private::chain_sub_sync::<$in_ty, $err_ty, _, _>(
                    $crate::__private::chain_next_sync::<$in_ty, _, _, $err_ty, _, _, _>(
                        $prev_expr,
                        |__marker| $crate::__xform_internal!(
                            @pool_entry sync_and_async (marker_in __marker) [$($seg)+]
                        ),
                    ),
                    $sub,
                    $s,
                    $crate::__xform_internal!(@opt_label ($($l)?)),
                )
            ))
            []
            [$($rest)*]
        )
    };

    // 4b. `pipe(sub)` / `pipe_async(sub)` after an intermediate fused segment in `async_only`
    (
        @split_pipes async_only (prev ($in_ty:ty) ($err_ty:ty) ($prev_expr:expr)) [$($seg:tt)+]
        [[($($l:literal)?) $s:literal pipe($sub:expr)] $($rest:tt)*]
    ) => {
        $crate::__xform_internal!(
            @split_pipes async_only
            (prev ($in_ty) ($err_ty) (
                $crate::__private::chain_sub_async::<$in_ty, $err_ty, _, _>(
                    $crate::__private::chain_next_async::<$in_ty, _, _, $err_ty, _, _, _>(
                        $prev_expr,
                        |__marker| $crate::__xform_internal!(
                            @pool_entry async_only (marker_in __marker) [$($seg)+]
                        ),
                    ),
                    $sub,
                    $s,
                    $crate::__xform_internal!(@opt_label ($($l)?)),
                )
            ))
            []
            [$($rest)*]
        )
    };
    (
        @split_pipes async_only (prev ($in_ty:ty) ($err_ty:ty) ($prev_expr:expr)) [$($seg:tt)+]
        [[($($l:literal)?) $s:literal pipe_async($sub:expr)] $($rest:tt)*]
    ) => {
        $crate::__xform_internal!(
            @split_pipes async_only
            (prev ($in_ty) ($err_ty) (
                $crate::__private::chain_sub_async::<$in_ty, $err_ty, _, _>(
                    $crate::__private::chain_next_async::<$in_ty, _, _, $err_ty, _, _, _>(
                        $prev_expr,
                        |__marker| $crate::__xform_internal!(
                            @pool_entry async_only (marker_in __marker) [$($seg)+]
                        ),
                    ),
                    $sub,
                    $s,
                    $crate::__xform_internal!(@opt_label ($($l)?)),
                )
            ))
            []
            [$($rest)*]
        )
    };

    // 5. Accumulate any non-`pipe` stage into the current fused segment
    (@split_pipes $mode:ident $origin:tt [$($seg:tt)*] [$head:tt $($rest:tt)*]) => {
        $crate::__xform_internal!(
            @split_pipes $mode $origin [$($seg)* $head] [$($rest)*]
        )
    };

    // 6. Terminal `@split_pipes` cases
    // 6a. No `pipe` stages appeared anywhere — single flat `Fused` struct (zero `Then` wrapper)
    (@split_pipes $mode:ident (root ($in_ty:ty) ($err_ty:ty)) [$($seg:tt)*] []) => {
        $crate::__xform_internal!(
            @pool_entry $mode (type_in ($in_ty) ($err_ty)) [$($seg)*]
        )
    };
    // 6b. `pipe(sub)` was the final stage
    (@split_pipes $mode:ident (prev ($in_ty:ty) ($err_ty:ty) ($prev_expr:expr)) [] []) => {
        $prev_expr
    };
    // 6c. Trailing fused stages after `pipe(sub)` in `sync_and_async`
    (@split_pipes sync_and_async (prev ($in_ty:ty) ($err_ty:ty) ($prev_expr:expr)) [$($seg:tt)+] []) => {
        $crate::__private::chain_next_sync::<$in_ty, _, _, $err_ty, _, _, _>(
            $prev_expr,
            |__marker| $crate::__xform_internal!(
                @pool_entry sync_and_async (marker_in __marker) [$($seg)+]
            ),
        )
    };
    // 6d. Trailing fused stages after `pipe(sub)` / `pipe_async(sub)` in `async_only`
    (@split_pipes async_only (prev ($in_ty:ty) ($err_ty:ty) ($prev_expr:expr)) [$($seg:tt)+] []) => {
        $crate::__private::chain_next_async::<$in_ty, _, _, $err_ty, _, _, _>(
            $prev_expr,
            |__marker| $crate::__xform_internal!(
                @pool_entry async_only (marker_in __marker) [$($seg)+]
            ),
        )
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
            + $crate::Describe
        {
            #[derive(::core::fmt::Debug, ::core::clone::Clone, ::core::marker::Copy)]
            struct __Named<__T>(__T);

            $crate::__xform_internal! { @impl_wrapper_sync __Named, ($in_ty), ($out_ty), ($err_ty) }
            $crate::__xform_internal! { @impl_wrapper_async __Named, ($in_ty), ($out_ty), ($err_ty) }
            $crate::__xform_internal! { @impl_wrapper_describe __Named, $name }

            __Named($crate::xform!($in_ty, $err_ty { $($body)* }))
        }
    };

    (@define_fn_emit async_only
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

            $crate::__xform_internal! { @impl_wrapper_async __Named, ($in_ty), ($out_ty), ($err_ty) }
            $crate::__xform_internal! { @impl_wrapper_describe __Named, $name }

            __Named($crate::__xform_internal!(@entry_async ($in_ty), ($err_ty), $($body)*))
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
                    + $crate::AsyncTransducer<$in_ty, Out = $out_ty, Err = $err_ty>
                    + $crate::Describe,
            > {
                $name($crate::xform!($in_ty, $err_ty { $($body)* }))
            }
        }

        $crate::__xform_internal! { @impl_wrapper_sync $name, ($in_ty), ($out_ty), ($err_ty) }
        $crate::__xform_internal! { @impl_wrapper_async $name, ($in_ty), ($out_ty), ($err_ty) }
        $crate::__xform_internal! { @impl_wrapper_describe $name, $name }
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
                impl $crate::AsyncTransducer<$in_ty, Out = $out_ty, Err = $err_ty>
                    + $crate::Describe,
            > {
                $name($crate::__xform_internal!(@entry_async ($in_ty), ($err_ty), $($body)*))
            }
        }

        $crate::__xform_internal! { @impl_wrapper_async $name, ($in_ty), ($out_ty), ($err_ty) }
        $crate::__xform_internal! { @impl_wrapper_describe $name, $name }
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

    // =========================================================================
    // PASS 2: 64-STAGE DISTINCT GENERIC PARAMETER POOL + `@analyze`
    // =========================================================================
    (@pool_entry $mode:ident $in_spec:tt [$($stages:tt)*]) => {
        $crate::__xform_internal!(
            @analyze
            $mode
            $in_spec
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
        @analyze $mode:ident $in_spec:tt $cur_ty:ty
        [($F:ident, $T:ident, $U:ident) $($pool:tt)*]
        [$($params:ident)*] [$($sbounds:tt)*] [$($abounds:tt)*]
        [$($ops_acc:ty),*] [$($st_acc:ty),*]
        $all:tt [[($($l:literal)?) $s:literal map($f:expr)] $($rest:tt)*]
    ) => {
        $crate::__xform_internal!(
            @analyze $mode $in_spec $T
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
        @analyze $mode:ident $in_spec:tt $cur_ty:ty
        [($F:ident, $T:ident, $U:ident) $($pool:tt)*]
        [$($params:ident)*] [$($sbounds:tt)*] [$($abounds:tt)*]
        [$($ops_acc:ty),*] [$($st_acc:ty),*]
        $all:tt [[($($l:literal)?) $s:literal filter($f:expr)] $($rest:tt)*]
    ) => {
        $crate::__xform_internal!(
            @analyze $mode $in_spec $cur_ty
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
        @analyze $mode:ident $in_spec:tt $cur_ty:ty
        [($F:ident, $T:ident, $U:ident) $($pool:tt)*]
        [$($params:ident)*] [$($sbounds:tt)*] [$($abounds:tt)*]
        [$($ops_acc:ty),*] [$($st_acc:ty),*]
        $all:tt [[($($l:literal)?) $s:literal filter_map($f:expr)] $($rest:tt)*]
    ) => {
        $crate::__xform_internal!(
            @analyze $mode $in_spec $T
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
        @analyze $mode:ident $in_spec:tt $cur_ty:ty
        [($F:ident, $T:ident, $U:ident) $($pool:tt)*]
        [$($params:ident)*] [$($sbounds:tt)*] [$($abounds:tt)*]
        [$($ops_acc:ty),*] [$($st_acc:ty),*]
        $all:tt [[($($l:literal)?) $s:literal inspect($f:expr)] $($rest:tt)*]
    ) => {
        $crate::__xform_internal!(
            @analyze $mode $in_spec $cur_ty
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
        @analyze $mode:ident $in_spec:tt $cur_ty:ty
        [($F:ident, $T:ident, $U:ident) $($pool:tt)*]
        [$($params:ident)*] [$($sbounds:tt)*] [$($abounds:tt)*]
        [$($ops_acc:ty),*] [$($st_acc:ty),*]
        $all:tt [[($($l:literal)?) $s:literal try_map($f:expr)] $($rest:tt)*]
    ) => {
        $crate::__xform_internal!(
            @analyze $mode $in_spec $T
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
        @analyze $mode:ident $in_spec:tt $cur_ty:ty
        [($F:ident, $T:ident, $U:ident) $($pool:tt)*]
        [$($params:ident)*] [$($sbounds:tt)*] [$($abounds:tt)*]
        [$($ops_acc:ty),*] [$($st_acc:ty),*]
        $all:tt [[($($l:literal)?) $s:literal try_filter($f:expr)] $($rest:tt)*]
    ) => {
        $crate::__xform_internal!(
            @analyze $mode $in_spec $cur_ty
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
        @analyze $mode:ident $in_spec:tt $cur_ty:ty
        [($F:ident, $T:ident, $U:ident) $($pool:tt)*]
        [$($params:ident)*] [$($sbounds:tt)*] [$($abounds:tt)*]
        [$($ops_acc:ty),*] [$($st_acc:ty),*]
        $all:tt [[($($l:literal)?) $s:literal flat_map($f:expr)] $($rest:tt)*]
    ) => {
        $crate::__xform_internal!(
            @analyze $mode $in_spec <$T as ::core::iter::IntoIterator>::Item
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
        @analyze $mode:ident $in_spec:tt $cur_ty:ty
        [$($pool:tt)*]
        [$($params:ident)*] [$($sbounds:tt)*] [$($abounds:tt)*]
        [$($ops_acc:ty),*] [$($st_acc:ty),*]
        $all:tt [[($($l:literal)?) $s:literal flatten()] $($rest:tt)*]
    ) => {
        $crate::__xform_internal!(
            @analyze $mode $in_spec <$cur_ty as ::core::iter::IntoIterator>::Item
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
        @analyze $mode:ident $in_spec:tt $cur_ty:ty
        [$($pool:tt)*]
        [$($params:ident)*] [$($sbounds:tt)*] [$($abounds:tt)*]
        [$($ops_acc:ty),*] [$($st_acc:ty),*]
        $all:tt [[($($l:literal)?) $s:literal take($n:expr)] $($rest:tt)*]
    ) => {
        $crate::__xform_internal!(
            @analyze $mode $in_spec $cur_ty
            [$($pool)*]
            [$($params)*]
            [$($sbounds)*]
            [$($abounds)*]
            [$($ops_acc),*]
            [$($st_acc,)* usize]
            $all [$($rest)*]
        )
    };

    (
        @analyze $mode:ident $in_spec:tt $cur_ty:ty
        [$($pool:tt)*]
        [$($params:ident)*] [$($sbounds:tt)*] [$($abounds:tt)*]
        [$($ops_acc:ty),*] [$($st_acc:ty),*]
        $all:tt [[($($l:literal)?) $s:literal skip($n:expr)] $($rest:tt)*]
    ) => {
        $crate::__xform_internal!(
            @analyze $mode $in_spec $cur_ty
            [$($pool)*]
            [$($params)*]
            [$($sbounds)*]
            [$($abounds)*]
            [$($ops_acc),*]
            [$($st_acc,)* usize]
            $all [$($rest)*]
        )
    };

    (
        @analyze $mode:ident $in_spec:tt $cur_ty:ty
        [($F:ident, $T:ident, $U:ident) $($pool:tt)*]
        [$($params:ident)*] [$($sbounds:tt)*] [$($abounds:tt)*]
        [$($ops_acc:ty),*] [$($st_acc:ty),*]
        $all:tt [[($($l:literal)?) $s:literal take_while($f:expr)] $($rest:tt)*]
    ) => {
        $crate::__xform_internal!(
            @analyze $mode $in_spec $cur_ty
            [$($pool)*]
            [$($params)* $F]
            [$($sbounds)* $F: ::core::ops::FnMut(&$cur_ty) -> bool,]
            [$($abounds)* $F: ::core::ops::FnMut(&$cur_ty) -> bool + ::core::marker::Send,]
            [$($ops_acc,)* $F]
            [$($st_acc,)* bool]
            $all [$($rest)*]
        )
    };

    (
        @analyze $mode:ident $in_spec:tt $cur_ty:ty
        [($F:ident, $T:ident, $U:ident) $($pool:tt)*]
        [$($params:ident)*] [$($sbounds:tt)*] [$($abounds:tt)*]
        [$($ops_acc:ty),*] [$($st_acc:ty),*]
        $all:tt [[($($l:literal)?) $s:literal skip_while($f:expr)] $($rest:tt)*]
    ) => {
        $crate::__xform_internal!(
            @analyze $mode $in_spec $cur_ty
            [$($pool)*]
            [$($params)* $F]
            [$($sbounds)* $F: ::core::ops::FnMut(&$cur_ty) -> bool,]
            [$($abounds)* $F: ::core::ops::FnMut(&$cur_ty) -> bool + ::core::marker::Send,]
            [$($ops_acc,)* $F]
            [$($st_acc,)* bool]
            $all [$($rest)*]
        )
    };

    (
        @analyze $mode:ident $in_spec:tt $cur_ty:ty
        [$($pool:tt)*]
        [$($params:ident)*] [$($sbounds:tt)*] [$($abounds:tt)*]
        [$($ops_acc:ty),*] [$($st_acc:ty),*]
        $all:tt [[($($l:literal)?) $s:literal enumerate()] $($rest:tt)*]
    ) => {
        $crate::__xform_internal!(
            @analyze $mode $in_spec (usize, $cur_ty)
            [$($pool)*]
            [$($params)*]
            [$($sbounds)*]
            [$($abounds)*]
            [$($ops_acc),*]
            [$($st_acc,)* usize]
            $all [$($rest)*]
        )
    };

    (
        @analyze $mode:ident $in_spec:tt $cur_ty:ty
        [$($pool:tt)*]
        [$($params:ident)*] [$($sbounds:tt)*] [$($abounds:tt)*]
        [$($ops_acc:ty),*] [$($st_acc:ty),*]
        $all:tt [[($($l:literal)?) $s:literal dedup()] $($rest:tt)*]
    ) => {
        $crate::__xform_internal!(
            @analyze $mode $in_spec $cur_ty
            [$($pool)*]
            [$($params)*]
            [$($sbounds)* $cur_ty: ::core::cmp::PartialEq + ::core::clone::Clone,]
            [$($abounds)* $cur_ty: ::core::cmp::PartialEq + ::core::clone::Clone + ::core::marker::Send,]
            [$($ops_acc),*]
            [$($st_acc,)* ::core::option::Option<$cur_ty>]
            $all [$($rest)*]
        )
    };

    (
        @analyze $mode:ident $in_spec:tt $cur_ty:ty
        [($F:ident, $T:ident, $U:ident) $($pool:tt)*]
        [$($params:ident)*] [$($sbounds:tt)*] [$($abounds:tt)*]
        [$($ops_acc:ty),*] [$($st_acc:ty),*]
        $all:tt [[($($l:literal)?) $s:literal scan($init:expr, $f:expr)] $($rest:tt)*]
    ) => {
        $crate::__xform_internal!(
            @analyze $mode $in_spec $U
            [$($pool)*]
            [$($params)* $F $T $U]
            [$($sbounds)* $F: ::core::ops::FnMut(&mut $T, $cur_ty) -> $U,]
            [
                $($abounds)*
                $F: ::core::ops::FnMut(&mut $T, $cur_ty) -> $U + ::core::marker::Send,
                $T: ::core::marker::Send,
                $U: ::core::marker::Send,
            ]
            [$($ops_acc,)* $F]
            [$($st_acc,)* $T]
            $all [$($rest)*]
        )
    };

    (
        @analyze $mode:ident $in_spec:tt $cur_ty:ty
        [($F:ident, $T:ident, $U:ident) $($pool:tt)*]
        [$($params:ident)*] [$($sbounds:tt)*] [$($abounds:tt)*]
        [$($ops_acc:ty),*] [$($st_acc:ty),*]
        $all:tt [[($($l:literal)?) $s:literal reduce($init:expr, $f:expr)] $($rest:tt)*]
    ) => {
        $crate::__xform_internal!(
            @analyze $mode $in_spec $T
            [$($pool)*]
            [$($params)* $F $T]
            [$($sbounds)* $F: ::core::ops::FnMut(&mut $T, $cur_ty),]
            [
                $($abounds)*
                $F: ::core::ops::FnMut(&mut $T, $cur_ty) + ::core::marker::Send,
                $T: ::core::marker::Send,
            ]
            [$($ops_acc,)* $F]
            [$($st_acc,)* ::core::option::Option<$T>]
            $all [$($rest)*]
        )
    };

    (
        @analyze $mode:ident $in_spec:tt $cur_ty:ty
        [$($pool:tt)*]
        [$($params:ident)*] [$($sbounds:tt)*] [$($abounds:tt)*]
        [$($ops_acc:ty),*] [$($st_acc:ty),*]
        $all:tt [[($($l:literal)?) $s:literal chunk($n:expr)] $($rest:tt)*]
    ) => {
        $crate::__xform_internal!(
            @analyze $mode $in_spec $crate::__private::Vec<$cur_ty>
            [$($pool)*]
            [$($params)*]
            [$($sbounds)*]
            [$($abounds)*]
            [$($ops_acc,)* usize]
            [$($st_acc,)* ::core::option::Option<$crate::__private::Vec<$cur_ty>>]
            $all [$($rest)*]
        )
    };

    (
        @analyze $mode:ident $in_spec:tt $cur_ty:ty
        [$($pool:tt)*]
        [$($params:ident)*] [$($sbounds:tt)*] [$($abounds:tt)*]
        [$($ops_acc:ty),*] [$($st_acc:ty),*]
        $all:tt [[($($l:literal)?) $s:literal batch($n:expr)] $($rest:tt)*]
    ) => {
        $crate::__xform_internal!(
            @analyze $mode $in_spec $crate::__private::Vec<$cur_ty>
            [$($pool)*]
            [$($params)*]
            [$($sbounds)*]
            [$($abounds)*]
            [$($ops_acc,)* usize]
            [$($st_acc,)* $crate::__private::Vec<$cur_ty>]
            $all [$($rest)*]
        )
    };

    (
        @analyze $mode:ident $in_spec:tt $cur_ty:ty
        [$($pool:tt)*]
        [$($params:ident)*] [$($sbounds:tt)*] [$($abounds:tt)*]
        [$($ops_acc:ty),*] [$($st_acc:ty),*]
        $all:tt [[($($l:literal)?) $s:literal chunk_timeout($n:expr, $dur:expr)] $($rest:tt)*]
    ) => {
        $crate::__xform_internal!(
            @analyze $mode $in_spec $crate::__private::Vec<$cur_ty>
            [$($pool)*]
            [$($params)*]
            [$($sbounds)*]
            [$($abounds)*]
            [$($ops_acc,)* usize]
            [$($st_acc,)* (
                ::core::option::Option<$crate::__private::Vec<$cur_ty>>,
                ::std::time::Duration,
                ::core::option::Option<::std::time::Instant>,
            )]
            $all [$($rest)*]
        )
    };

    (
        @analyze $mode:ident $in_spec:tt $cur_ty:ty
        [($F:ident, $T:ident, $U:ident) $($pool:tt)*]
        [$($params:ident)*] [$($sbounds:tt)*] [$($abounds:tt)*]
        [$($ops_acc:ty),*] [$($st_acc:ty),*]
        $all:tt [[($($l:literal)?) $s:literal map_async($f:expr)] $($rest:tt)*]
    ) => {
        $crate::__xform_internal!(
            @analyze $mode $in_spec $U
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
        @analyze $mode:ident $in_spec:tt $cur_ty:ty
        [($F:ident, $T:ident, $U:ident) $($pool:tt)*]
        [$($params:ident)*] [$($sbounds:tt)*] [$($abounds:tt)*]
        [$($ops_acc:ty),*] [$($st_acc:ty),*]
        $all:tt [[($($l:literal)?) $s:literal and_then_async($f:expr)] $($rest:tt)*]
    ) => {
        $crate::__xform_internal!(
            @analyze $mode $in_spec $U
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
        @analyze $mode:ident $in_spec:tt $cur_ty:ty
        [($F:ident, $T:ident, $U:ident) $($pool:tt)*]
        [$($params:ident)*] [$($sbounds:tt)*] [$($abounds:tt)*]
        [$($ops_acc:ty),*] [$($st_acc:ty),*]
        $all:tt [[($($l:literal)?) $s:literal filter_map_async($f:expr)] $($rest:tt)*]
    ) => {
        $crate::__xform_internal!(
            @analyze $mode $in_spec $U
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
        @analyze $mode:ident $in_spec:tt $cur_ty:ty
        [($F:ident, $T:ident, $U:ident) $($pool:tt)*]
        [$($params:ident)*] [$($sbounds:tt)*] [$($abounds:tt)*]
        [$($ops_acc:ty),*] [$($st_acc:ty),*]
        $all:tt [[($($l:literal)?) $s:literal try_filter_map_async($f:expr)] $($rest:tt)*]
    ) => {
        $crate::__xform_internal!(
            @analyze $mode $in_spec $U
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
        @analyze $mode:ident $in_spec:tt $cur_ty:ty
        []
        [$($params:ident)*] [$($sbounds:tt)*] [$($abounds:tt)*]
        [$($ops_acc:ty),*] [$($st_acc:ty),*]
        $all:tt [$next:tt $($rest:tt)*]
    ) => {
        ::core::compile_error!(
            "xform!: single macro segment exceeded 64 closure stages; split sub-pipelines with `pipe(...)` or `.then(...)`"
        )
    };

    // Terminal `@analyze`: emit struct + trait impls + bound constructor expression
    (
        @analyze sync_and_async $in_spec:tt $out_ty:ty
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
        $crate::__xform_internal!(
            @emit_describe_impl (false) ($out_ty) [$($params)*] [$($sbounds)*]
            [$($ops_acc),*] [$($st_acc),*] [$($stages)*]
        );

        $crate::__xform_internal!(@construct_sync $in_spec [$($stages)*])
    }};

    (
        @analyze async_only $in_spec:tt $out_ty:ty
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
        $crate::__xform_internal!(
            @emit_describe_impl (true) ($out_ty) [$($params)*] [$($abounds)*]
            [$($ops_acc),*] [$($st_acc),*] [$($stages)*]
        );

        $crate::__xform_internal!(@construct_async $in_spec [$($stages)*])
    }};

    (@construct_sync (type_in ($in_ty:ty) ($err_ty:ty)) [$($stages:tt)*]) => {{
        let __builder = $crate::__xform_internal!(
            @build_chain ($crate::__private::FusedBuilder::<$in_ty, $in_ty, $err_ty, (), ()>::new())
            $($stages)*
        );
        $crate::__private::make_sync::<$in_ty, _, $err_ty, _, _, _>(__builder, __Xform::new)
    }};
    (@construct_sync (marker_in $marker:ident) [$($stages:tt)*]) => {{
        let __builder = $crate::__xform_internal!(
            @build_chain ($crate::__private::FusedBuilder::from_marker($marker))
            $($stages)*
        );
        $crate::__private::make_sync_from_marker($marker, __builder, __Xform::new)
    }};
    (@construct_async (type_in ($in_ty:ty) ($err_ty:ty)) [$($stages:tt)*]) => {{
        let __builder = $crate::__xform_internal!(
            @build_chain ($crate::__private::FusedBuilder::<$in_ty, $in_ty, $err_ty, (), ()>::new())
            $($stages)*
        );
        $crate::__private::make_async::<$in_ty, _, $err_ty, _, _, _>(__builder, __Xform::new)
    }};
    (@construct_async (marker_in $marker:ident) [$($stages:tt)*]) => {{
        let __builder = $crate::__xform_internal!(
            @build_chain ($crate::__private::FusedBuilder::from_marker($marker))
            $($stages)*
        );
        $crate::__private::make_async_from_marker($marker, __builder, __Xform::new)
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
    (@build_chain ($acc:expr) [($($l:literal)?) $s:literal take($n:expr)] $($rest:tt)*) => {
        $crate::__xform_internal!(@build_chain ($acc.take($n)) $($rest)*)
    };
    (@build_chain ($acc:expr) [($($l:literal)?) $s:literal skip($n:expr)] $($rest:tt)*) => {
        $crate::__xform_internal!(@build_chain ($acc.skip($n)) $($rest)*)
    };
    (@build_chain ($acc:expr) [($($l:literal)?) $s:literal take_while($f:expr)] $($rest:tt)*) => {
        $crate::__xform_internal!(@build_chain ($acc.take_while($f)) $($rest)*)
    };
    (@build_chain ($acc:expr) [($($l:literal)?) $s:literal skip_while($f:expr)] $($rest:tt)*) => {
        $crate::__xform_internal!(@build_chain ($acc.skip_while($f)) $($rest)*)
    };
    (@build_chain ($acc:expr) [($($l:literal)?) $s:literal enumerate()] $($rest:tt)*) => {
        $crate::__xform_internal!(@build_chain ($acc.enumerate()) $($rest)*)
    };
    (@build_chain ($acc:expr) [($($l:literal)?) $s:literal dedup()] $($rest:tt)*) => {
        $crate::__xform_internal!(@build_chain ($acc.dedup()) $($rest)*)
    };
    (@build_chain ($acc:expr) [($($l:literal)?) $s:literal scan($init:expr, $f:expr)] $($rest:tt)*) => {
        $crate::__xform_internal!(@build_chain ($acc.scan($init, $f)) $($rest)*)
    };
    (@build_chain ($acc:expr) [($($l:literal)?) $s:literal reduce($init:expr, $f:expr)] $($rest:tt)*) => {
        $crate::__xform_internal!(@build_chain ($acc.reduce($init, $f)) $($rest)*)
    };
    (@build_chain ($acc:expr) [($($l:literal)?) $s:literal chunk($n:expr)] $($rest:tt)*) => {
        $crate::__xform_internal!(@build_chain ($acc.chunk($n)) $($rest)*)
    };
    (@build_chain ($acc:expr) [($($l:literal)?) $s:literal batch($n:expr)] $($rest:tt)*) => {
        $crate::__xform_internal!(@build_chain ($acc.batch($n)) $($rest)*)
    };
    (@build_chain ($acc:expr) [($($l:literal)?) $s:literal chunk_timeout($n:expr, $dur:expr)] $($rest:tt)*) => {
        $crate::__xform_internal!(@build_chain ($acc.chunk_timeout($n, $dur)) $($rest)*)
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
                let mut __flow = $crate::StepFlow::Continue;
                '__item: {
                    $crate::__xform_internal!(
                        @emit_sync self, __val, '__item, __flow, __on_item, [], [], $($stages)*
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
                $crate::__xform_internal!(
                    @flush_sync self, __on_item, [], [], $($stages)*
                );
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
                        let __resumed = $crate::__xform_internal!(
                            @resume_iter self, __done, __cut_resume, [], [], $($stages)*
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
                                    let __stepped = $crate::__xform_internal!(
                                        @step_iter self, __val, __done, __cut_step, [], [], $($stages)*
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
                        let __flushed = $crate::__xform_internal!(
                            @flush_iter self, __done, __cut_flush, __progressed, [], [], $($stages)*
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

    // `@emit_sync` stages
    (@emit_sync $self:ident, $val:ident, $lbl:lifetime, $flow:ident, $sink:ident, [$($od:tt)*], [$($sd:tt)*],) => {
        if let ::core::ops::ControlFlow::Break(()) = ($sink)($val)? {
            $flow = $crate::StepFlow::SinkClosed;
            break $lbl;
        }
    };
    (
        @emit_sync $self:ident, $val:ident, $lbl:lifetime, $flow:ident, $sink:ident,
        [$($od:tt)*], [$($sd:tt)*], [($($l:literal)?) $s:literal map($f:expr)] $($rest:tt)*
    ) => {
        $crate::__xform_internal!(@trace_stage ($($l)?) $s);
        let $val = ($crate::__xform_internal!(@slot $self.0.ops, [$($od)*]))($val);
        $crate::__xform_internal!(@emit_sync $self, $val, $lbl, $flow, $sink, [$($od)* o], [$($sd)*], $($rest)*);
    };
    (
        @emit_sync $self:ident, $val:ident, $lbl:lifetime, $flow:ident, $sink:ident,
        [$($od:tt)*], [$($sd:tt)*], [($($l:literal)?) $s:literal filter($f:expr)] $($rest:tt)*
    ) => {
        $crate::__xform_internal!(@trace_stage ($($l)?) $s);
        if !($crate::__xform_internal!(@slot $self.0.ops, [$($od)*]))(&$val) {
            break $lbl;
        }
        $crate::__xform_internal!(@emit_sync $self, $val, $lbl, $flow, $sink, [$($od)* o], [$($sd)*], $($rest)*);
    };
    (
        @emit_sync $self:ident, $val:ident, $lbl:lifetime, $flow:ident, $sink:ident,
        [$($od:tt)*], [$($sd:tt)*], [($($l:literal)?) $s:literal filter_map($f:expr)] $($rest:tt)*
    ) => {
        $crate::__xform_internal!(@trace_stage ($($l)?) $s);
        let ::core::option::Option::Some($val) =
            ($crate::__xform_internal!(@slot $self.0.ops, [$($od)*]))($val)
        else {
            break $lbl;
        };
        $crate::__xform_internal!(@emit_sync $self, $val, $lbl, $flow, $sink, [$($od)* o], [$($sd)*], $($rest)*);
    };
    (
        @emit_sync $self:ident, $val:ident, $lbl:lifetime, $flow:ident, $sink:ident,
        [$($od:tt)*], [$($sd:tt)*], [($($l:literal)?) $s:literal inspect($f:expr)] $($rest:tt)*
    ) => {
        $crate::__xform_internal!(@trace_stage ($($l)?) $s);
        ($crate::__xform_internal!(@slot $self.0.ops, [$($od)*]))(&$val);
        $crate::__xform_internal!(@emit_sync $self, $val, $lbl, $flow, $sink, [$($od)* o], [$($sd)*], $($rest)*);
    };
    (
        @emit_sync $self:ident, $val:ident, $lbl:lifetime, $flow:ident, $sink:ident,
        [$($od:tt)*], [$($sd:tt)*], [($($l:literal)?) $s:literal try_map($f:expr)] $($rest:tt)*
    ) => {
        $crate::__xform_internal!(@trace_stage ($($l)?) $s);
        let $val = match ($crate::__xform_internal!(@slot $self.0.ops, [$($od)*]))($val) {
            ::core::result::Result::Ok(__ok) => __ok,
            ::core::result::Result::Err(__err) => {
                $crate::__xform_internal!(@trace_error ($($l)?) $s);
                return ::core::result::Result::Err(__err);
            }
        };
        $crate::__xform_internal!(@emit_sync $self, $val, $lbl, $flow, $sink, [$($od)* o], [$($sd)*], $($rest)*);
    };
    (
        @emit_sync $self:ident, $val:ident, $lbl:lifetime, $flow:ident, $sink:ident,
        [$($od:tt)*], [$($sd:tt)*], [($($l:literal)?) $s:literal try_filter($f:expr)] $($rest:tt)*
    ) => {
        $crate::__xform_internal!(@trace_stage ($($l)?) $s);
        let __keep = match ($crate::__xform_internal!(@slot $self.0.ops, [$($od)*]))(&$val) {
            ::core::result::Result::Ok(__ok) => __ok,
            ::core::result::Result::Err(__err) => {
                $crate::__xform_internal!(@trace_error ($($l)?) $s);
                return ::core::result::Result::Err(__err);
            }
        };
        if !__keep {
            break $lbl;
        }
        $crate::__xform_internal!(@emit_sync $self, $val, $lbl, $flow, $sink, [$($od)* o], [$($sd)*], $($rest)*);
    };
    (
        @emit_sync $self:ident, $val:ident, $lbl:lifetime, $flow:ident, $sink:ident,
        [$($od:tt)*], [$($sd:tt)*], [($($l:literal)?) $s:literal flat_map($f:expr)] $($rest:tt)*
    ) => {
        $crate::__xform_internal!(@trace_stage ($($l)?) $s);
        let __iter = ::core::iter::IntoIterator::into_iter(
            ($crate::__xform_internal!(@slot $self.0.ops, [$($od)*]))($val),
        );
        for __sub in __iter {
            '__sub_item: {
                let $val = __sub;
                $crate::__xform_internal!(
                    @emit_sync $self, $val, '__sub_item, $flow, $sink, [$($od)* o], [$($sd)* s], $($rest)*
                );
            }
            if !::core::matches!($flow, $crate::StepFlow::Continue) {
                break $lbl;
            }
        }
    };
    (
        @emit_sync $self:ident, $val:ident, $lbl:lifetime, $flow:ident, $sink:ident,
        [$($od:tt)*], [$($sd:tt)*], [($($l:literal)?) $s:literal flatten()] $($rest:tt)*
    ) => {
        $crate::__xform_internal!(@trace_stage ($($l)?) $s);
        let __iter = ::core::iter::IntoIterator::into_iter($val);
        for __sub in __iter {
            '__sub_item: {
                let $val = __sub;
                $crate::__xform_internal!(
                    @emit_sync $self, $val, '__sub_item, $flow, $sink, [$($od)*], [$($sd)* s], $($rest)*
                );
            }
            if !::core::matches!($flow, $crate::StepFlow::Continue) {
                break $lbl;
            }
        }
    };
    (
        @emit_sync $self:ident, $val:ident, $lbl:lifetime, $flow:ident, $sink:ident,
        [$($od:tt)*], [$($sd:tt)*], [($($l:literal)?) $s:literal take($n:expr)] $($rest:tt)*
    ) => {
        $crate::__xform_internal!(@trace_stage ($($l)?) $s);
        let __rem = &mut ($crate::__xform_internal!(@slot $self.0.state, [$($sd)*]));
        if *__rem == 0 {
            $flow = $crate::StepFlow::SourceDone;
            break $lbl;
        }
        *__rem -= 1;
        let __exhausted = *__rem == 0;
        '__take_sub: {
            $crate::__xform_internal!(
                @emit_sync $self, $val, '__take_sub, $flow, $sink, [$($od)*], [$($sd)* s], $($rest)*
            );
        }
        if ::core::matches!($flow, $crate::StepFlow::Continue) && __exhausted {
            $flow = $crate::StepFlow::SourceDone;
        }
        if !::core::matches!($flow, $crate::StepFlow::Continue) {
            break $lbl;
        }
    };
    (
        @emit_sync $self:ident, $val:ident, $lbl:lifetime, $flow:ident, $sink:ident,
        [$($od:tt)*], [$($sd:tt)*], [($($l:literal)?) $s:literal skip($n:expr)] $($rest:tt)*
    ) => {
        $crate::__xform_internal!(@trace_stage ($($l)?) $s);
        let __rem = &mut ($crate::__xform_internal!(@slot $self.0.state, [$($sd)*]));
        if *__rem > 0 {
            *__rem -= 1;
            break $lbl;
        }
        $crate::__xform_internal!(@emit_sync $self, $val, $lbl, $flow, $sink, [$($od)*], [$($sd)* s], $($rest)*);
    };
    (
        @emit_sync $self:ident, $val:ident, $lbl:lifetime, $flow:ident, $sink:ident,
        [$($od:tt)*], [$($sd:tt)*], [($($l:literal)?) $s:literal take_while($f:expr)] $($rest:tt)*
    ) => {
        $crate::__xform_internal!(@trace_stage ($($l)?) $s);
        if !($crate::__xform_internal!(@slot $self.0.state, [$($sd)*])) {
            $flow = $crate::StepFlow::SourceDone;
            break $lbl;
        }
        if !($crate::__xform_internal!(@slot $self.0.ops, [$($od)*]))(&$val) {
            $crate::__xform_internal!(@slot $self.0.state, [$($sd)*]) = false;
            $flow = $crate::StepFlow::SourceDone;
            break $lbl;
        }
        $crate::__xform_internal!(@emit_sync $self, $val, $lbl, $flow, $sink, [$($od)* o], [$($sd)* s], $($rest)*);
    };
    (
        @emit_sync $self:ident, $val:ident, $lbl:lifetime, $flow:ident, $sink:ident,
        [$($od:tt)*], [$($sd:tt)*], [($($l:literal)?) $s:literal skip_while($f:expr)] $($rest:tt)*
    ) => {
        $crate::__xform_internal!(@trace_stage ($($l)?) $s);
        if $crate::__xform_internal!(@slot $self.0.state, [$($sd)*]) {
            if ($crate::__xform_internal!(@slot $self.0.ops, [$($od)*]))(&$val) {
                break $lbl;
            }
            $crate::__xform_internal!(@slot $self.0.state, [$($sd)*]) = false;
        }
        $crate::__xform_internal!(@emit_sync $self, $val, $lbl, $flow, $sink, [$($od)* o], [$($sd)* s], $($rest)*);
    };
    (
        @emit_sync $self:ident, $val:ident, $lbl:lifetime, $flow:ident, $sink:ident,
        [$($od:tt)*], [$($sd:tt)*], [($($l:literal)?) $s:literal enumerate()] $($rest:tt)*
    ) => {
        $crate::__xform_internal!(@trace_stage ($($l)?) $s);
        let __counter = &mut ($crate::__xform_internal!(@slot $self.0.state, [$($sd)*]));
        let __idx = *__counter;
        *__counter += 1;
        let $val = (__idx, $val);
        $crate::__xform_internal!(@emit_sync $self, $val, $lbl, $flow, $sink, [$($od)*], [$($sd)* s], $($rest)*);
    };
    (
        @emit_sync $self:ident, $val:ident, $lbl:lifetime, $flow:ident, $sink:ident,
        [$($od:tt)*], [$($sd:tt)*], [($($l:literal)?) $s:literal dedup()] $($rest:tt)*
    ) => {
        $crate::__xform_internal!(@trace_stage ($($l)?) $s);
        {
            let __last = &mut ($crate::__xform_internal!(@slot $self.0.state, [$($sd)*]));
            if let ::core::option::Option::Some(__prev) = __last.as_ref() {
                if *__prev == $val {
                    break $lbl;
                }
            }
            *__last = ::core::option::Option::Some(::core::clone::Clone::clone(&$val));
        }
        $crate::__xform_internal!(@emit_sync $self, $val, $lbl, $flow, $sink, [$($od)*], [$($sd)* s], $($rest)*);
    };
    (
        @emit_sync $self:ident, $val:ident, $lbl:lifetime, $flow:ident, $sink:ident,
        [$($od:tt)*], [$($sd:tt)*], [($($l:literal)?) $s:literal scan($init:expr, $f:expr)] $($rest:tt)*
    ) => {
        $crate::__xform_internal!(@trace_stage ($($l)?) $s);
        let $val = ($crate::__xform_internal!(@slot $self.0.ops, [$($od)*]))(
            &mut ($crate::__xform_internal!(@slot $self.0.state, [$($sd)*])),
            $val,
        );
        $crate::__xform_internal!(@emit_sync $self, $val, $lbl, $flow, $sink, [$($od)* o], [$($sd)* s], $($rest)*);
    };
    (
        @emit_sync $self:ident, $val:ident, $lbl:lifetime, $flow:ident, $sink:ident,
        [$($od:tt)*], [$($sd:tt)*], [($($l:literal)?) $s:literal reduce($init:expr, $f:expr)] $($rest:tt)*
    ) => {
        $crate::__xform_internal!(@trace_stage ($($l)?) $s);
        if let ::core::option::Option::Some(__acc) =
            ($crate::__xform_internal!(@slot $self.0.state, [$($sd)*])).as_mut()
        {
            ($crate::__xform_internal!(@slot $self.0.ops, [$($od)*]))(__acc, $val);
        }
        break $lbl;
    };
    (
        @emit_sync $self:ident, $val:ident, $lbl:lifetime, $flow:ident, $sink:ident,
        [$($od:tt)*], [$($sd:tt)*], [($($l:literal)?) $s:literal chunk($n:expr)] $($rest:tt)*
    ) => {
        $crate::__xform_internal!(@trace_stage ($($l)?) $s);
        let __n: usize = $crate::__xform_internal!(@slot $self.0.ops, [$($od)*]);
        let __emit_chunk = match ($crate::__xform_internal!(@slot $self.0.state, [$($sd)*])).as_mut() {
            ::core::option::Option::Some(__buf) => {
                if __buf.is_empty() && __buf.capacity() < __n {
                    __buf.reserve(__n);
                }
                __buf.push($val);
                if __buf.len() >= __n {
                    ::core::option::Option::Some(::core::mem::take(__buf))
                } else {
                    ::core::option::Option::None
                }
            }
            ::core::option::Option::None => ::core::option::Option::None,
        };
        let ::core::option::Option::Some($val) = __emit_chunk else {
            break $lbl;
        };
        $crate::__xform_internal!(@emit_sync $self, $val, $lbl, $flow, $sink, [$($od)* o], [$($sd)* s], $($rest)*);
    };
    (
        @emit_sync $self:ident, $val:ident, $lbl:lifetime, $flow:ident, $sink:ident,
        [$($od:tt)*], [$($sd:tt)*], [($($l:literal)?) $s:literal batch($n:expr)] $($rest:tt)*
    ) => {
        $crate::__xform_internal!(@trace_stage ($($l)?) $s);
        let __n: usize = $crate::__xform_internal!(@slot $self.0.ops, [$($od)*]);
        let __emit_batch = {
            let __buf = &mut ($crate::__xform_internal!(@slot $self.0.state, [$($sd)*]));
            if __buf.is_empty() && __buf.capacity() < __n {
                __buf.reserve(__n);
            }
            __buf.push($val);
            if __buf.len() >= __n {
                ::core::option::Option::Some(::core::mem::take(__buf))
            } else {
                ::core::option::Option::None
            }
        };
        let ::core::option::Option::Some($val) = __emit_batch else {
            break $lbl;
        };
        $crate::__xform_internal!(@emit_sync $self, $val, $lbl, $flow, $sink, [$($od)* o], [$($sd)* s], $($rest)*);
    };

    // `@flush_sync` (cascades upstream-to-downstream sequentially)
    (@flush_sync $self:ident, $sink:ident, [$($od:tt)*], [$($sd:tt)*],) => {};
    (
        @flush_sync $self:ident, $sink:ident, [$($od:tt)*], [$($sd:tt)*],
        [($($l:literal)?) $s:literal chunk($n:expr)] $($rest:tt)*
    ) => {
        if let ::core::option::Option::Some(__buf) =
            ($crate::__xform_internal!(@slot $self.0.state, [$($sd)*])).take()
        {
            if !__buf.is_empty() {
                let mut __stage_flow = $crate::StepFlow::Continue;
                '__flush_item: {
                    let __fval = __buf;
                    $crate::__xform_internal!(
                        @emit_sync $self, __fval, '__flush_item, __stage_flow, $sink,
                        [$($od)* o], [$($sd)* s], $($rest)*
                    );
                }
                if ::core::matches!(__stage_flow, $crate::StepFlow::SinkClosed) {
                    return ::core::result::Result::Ok($crate::StepFlow::SinkClosed);
                }
            }
        }
        $crate::__xform_internal!(@flush_sync $self, $sink, [$($od)* o], [$($sd)* s], $($rest)*);
    };
    (
        @flush_sync $self:ident, $sink:ident, [$($od:tt)*], [$($sd:tt)*],
        [($($l:literal)?) $s:literal reduce($init:expr, $f:expr)] $($rest:tt)*
    ) => {
        if let ::core::option::Option::Some(__acc) =
            ($crate::__xform_internal!(@slot $self.0.state, [$($sd)*])).take()
        {
            let mut __stage_flow = $crate::StepFlow::Continue;
            '__flush_item: {
                let __fval = __acc;
                $crate::__xform_internal!(
                    @emit_sync $self, __fval, '__flush_item, __stage_flow, $sink,
                    [$($od)* o], [$($sd)* s], $($rest)*
                );
            }
            if ::core::matches!(__stage_flow, $crate::StepFlow::SinkClosed) {
                return ::core::result::Result::Ok($crate::StepFlow::SinkClosed);
            }
        }
        $crate::__xform_internal!(@flush_sync $self, $sink, [$($od)* o], [$($sd)* s], $($rest)*);
    };
    (
        @flush_sync $self:ident, $sink:ident, [$($od:tt)*], [$($sd:tt)*],
        [($($l:literal)?) $s:literal batch($n:expr)] $($rest:tt)*
    ) => {
        ($crate::__xform_internal!(@slot $self.0.state, [$($sd)*])).clear();
        $crate::__xform_internal!(@flush_sync $self, $sink, [$($od)* o], [$($sd)* s], $($rest)*);
    };
    (
        @flush_sync $self:ident, $sink:ident, [$($od:tt)*], [$($sd:tt)*],
        [($($l:literal)?) $s:literal map($f:expr)] $($rest:tt)*
    ) => {
        $crate::__xform_internal!(@flush_sync $self, $sink, [$($od)* o], [$($sd)*], $($rest)*);
    };
    (
        @flush_sync $self:ident, $sink:ident, [$($od:tt)*], [$($sd:tt)*],
        [($($l:literal)?) $s:literal filter($f:expr)] $($rest:tt)*
    ) => {
        $crate::__xform_internal!(@flush_sync $self, $sink, [$($od)* o], [$($sd)*], $($rest)*);
    };
    (
        @flush_sync $self:ident, $sink:ident, [$($od:tt)*], [$($sd:tt)*],
        [($($l:literal)?) $s:literal filter_map($f:expr)] $($rest:tt)*
    ) => {
        $crate::__xform_internal!(@flush_sync $self, $sink, [$($od)* o], [$($sd)*], $($rest)*);
    };
    (
        @flush_sync $self:ident, $sink:ident, [$($od:tt)*], [$($sd:tt)*],
        [($($l:literal)?) $s:literal inspect($f:expr)] $($rest:tt)*
    ) => {
        $crate::__xform_internal!(@flush_sync $self, $sink, [$($od)* o], [$($sd)*], $($rest)*);
    };
    (
        @flush_sync $self:ident, $sink:ident, [$($od:tt)*], [$($sd:tt)*],
        [($($l:literal)?) $s:literal try_map($f:expr)] $($rest:tt)*
    ) => {
        $crate::__xform_internal!(@flush_sync $self, $sink, [$($od)* o], [$($sd)*], $($rest)*);
    };
    (
        @flush_sync $self:ident, $sink:ident, [$($od:tt)*], [$($sd:tt)*],
        [($($l:literal)?) $s:literal try_filter($f:expr)] $($rest:tt)*
    ) => {
        $crate::__xform_internal!(@flush_sync $self, $sink, [$($od)* o], [$($sd)*], $($rest)*);
    };
    (
        @flush_sync $self:ident, $sink:ident, [$($od:tt)*], [$($sd:tt)*],
        [($($l:literal)?) $s:literal flat_map($f:expr)] $($rest:tt)*
    ) => {
        $crate::__xform_internal!(@flush_sync $self, $sink, [$($od)* o], [$($sd)* s], $($rest)*);
    };
    (
        @flush_sync $self:ident, $sink:ident, [$($od:tt)*], [$($sd:tt)*],
        [($($l:literal)?) $s:literal flatten()] $($rest:tt)*
    ) => {
        $crate::__xform_internal!(@flush_sync $self, $sink, [$($od)*], [$($sd)* s], $($rest)*);
    };
    (
        @flush_sync $self:ident, $sink:ident, [$($od:tt)*], [$($sd:tt)*],
        [($($l:literal)?) $s:literal take($n:expr)] $($rest:tt)*
    ) => {
        $crate::__xform_internal!(@flush_sync $self, $sink, [$($od)*], [$($sd)* s], $($rest)*);
    };
    (
        @flush_sync $self:ident, $sink:ident, [$($od:tt)*], [$($sd:tt)*],
        [($($l:literal)?) $s:literal skip($n:expr)] $($rest:tt)*
    ) => {
        $crate::__xform_internal!(@flush_sync $self, $sink, [$($od)*], [$($sd)* s], $($rest)*);
    };
    (
        @flush_sync $self:ident, $sink:ident, [$($od:tt)*], [$($sd:tt)*],
        [($($l:literal)?) $s:literal take_while($f:expr)] $($rest:tt)*
    ) => {
        $crate::__xform_internal!(@flush_sync $self, $sink, [$($od)* o], [$($sd)* s], $($rest)*);
    };
    (
        @flush_sync $self:ident, $sink:ident, [$($od:tt)*], [$($sd:tt)*],
        [($($l:literal)?) $s:literal skip_while($f:expr)] $($rest:tt)*
    ) => {
        $crate::__xform_internal!(@flush_sync $self, $sink, [$($od)* o], [$($sd)* s], $($rest)*);
    };
    (
        @flush_sync $self:ident, $sink:ident, [$($od:tt)*], [$($sd:tt)*],
        [($($l:literal)?) $s:literal enumerate()] $($rest:tt)*
    ) => {
        $crate::__xform_internal!(@flush_sync $self, $sink, [$($od)*], [$($sd)* s], $($rest)*);
    };
    (
        @flush_sync $self:ident, $sink:ident, [$($od:tt)*], [$($sd:tt)*],
        [($($l:literal)?) $s:literal dedup()] $($rest:tt)*
    ) => {
        $crate::__xform_internal!(@flush_sync $self, $sink, [$($od)*], [$($sd)* s], $($rest)*);
    };
    (
        @flush_sync $self:ident, $sink:ident, [$($od:tt)*], [$($sd:tt)*],
        [($($l:literal)?) $s:literal scan($init:expr, $f:expr)] $($rest:tt)*
    ) => {
        $crate::__xform_internal!(@flush_sync $self, $sink, [$($od)* o], [$($sd)* s], $($rest)*);
    };

    // `@resume_iter` (drains active `flat_map` / `flatten` iterators depth-first)
    (@resume_iter $self:ident, $done:ident, $cut:ident, [$($od:tt)*], [$($sd:tt)*],) => {
        ::core::option::Option::None
    };
    (
        @resume_iter $self:ident, $done:ident, $cut:ident, [$($od:tt)*], [$($sd:tt)*],
        [($($l:literal)?) $s:literal flat_map($f:expr)] $($rest:tt)*
    ) => {{
        let __deep = $crate::__xform_internal!(
            @resume_iter $self, $done, $cut, [$($od)* o], [$($sd)* s], $($rest)*
        );
        if $cut {
            $crate::__xform_internal!(@slot $self.0.state, [$($sd)*]) = ::core::option::Option::None;
        }
        if let ::core::option::Option::Some(__res) = __deep {
            ::core::option::Option::Some(__res)
        } else if $cut {
            ::core::option::Option::None
        } else {
            $crate::__xform_internal!(
                @drain_flat_slot $self, $done, $cut, [$($od)* o], [$($sd)*], $($rest)*
            )
        }
    }};
    (
        @resume_iter $self:ident, $done:ident, $cut:ident, [$($od:tt)*], [$($sd:tt)*],
        [($($l:literal)?) $s:literal flatten()] $($rest:tt)*
    ) => {{
        let __deep = $crate::__xform_internal!(
            @resume_iter $self, $done, $cut, [$($od)*], [$($sd)* s], $($rest)*
        );
        if $cut {
            $crate::__xform_internal!(@slot $self.0.state, [$($sd)*]) = ::core::option::Option::None;
        }
        if let ::core::option::Option::Some(__res) = __deep {
            ::core::option::Option::Some(__res)
        } else if $cut {
            ::core::option::Option::None
        } else {
            $crate::__xform_internal!(
                @drain_flat_slot $self, $done, $cut, [$($od)*], [$($sd)*], $($rest)*
            )
        }
    }};
    (
        @resume_iter $self:ident, $done:ident, $cut:ident, [$($od:tt)*], [$($sd:tt)*],
        [($($l:literal)?) $s:literal map($f:expr)] $($rest:tt)*
    ) => {
        $crate::__xform_internal!(@resume_iter $self, $done, $cut, [$($od)* o], [$($sd)*], $($rest)*)
    };
    (
        @resume_iter $self:ident, $done:ident, $cut:ident, [$($od:tt)*], [$($sd:tt)*],
        [($($l:literal)?) $s:literal filter($f:expr)] $($rest:tt)*
    ) => {
        $crate::__xform_internal!(@resume_iter $self, $done, $cut, [$($od)* o], [$($sd)*], $($rest)*)
    };
    (
        @resume_iter $self:ident, $done:ident, $cut:ident, [$($od:tt)*], [$($sd:tt)*],
        [($($l:literal)?) $s:literal filter_map($f:expr)] $($rest:tt)*
    ) => {
        $crate::__xform_internal!(@resume_iter $self, $done, $cut, [$($od)* o], [$($sd)*], $($rest)*)
    };
    (
        @resume_iter $self:ident, $done:ident, $cut:ident, [$($od:tt)*], [$($sd:tt)*],
        [($($l:literal)?) $s:literal inspect($f:expr)] $($rest:tt)*
    ) => {
        $crate::__xform_internal!(@resume_iter $self, $done, $cut, [$($od)* o], [$($sd)*], $($rest)*)
    };
    (
        @resume_iter $self:ident, $done:ident, $cut:ident, [$($od:tt)*], [$($sd:tt)*],
        [($($l:literal)?) $s:literal try_map($f:expr)] $($rest:tt)*
    ) => {
        $crate::__xform_internal!(@resume_iter $self, $done, $cut, [$($od)* o], [$($sd)*], $($rest)*)
    };
    (
        @resume_iter $self:ident, $done:ident, $cut:ident, [$($od:tt)*], [$($sd:tt)*],
        [($($l:literal)?) $s:literal try_filter($f:expr)] $($rest:tt)*
    ) => {
        $crate::__xform_internal!(@resume_iter $self, $done, $cut, [$($od)* o], [$($sd)*], $($rest)*)
    };
    (
        @resume_iter $self:ident, $done:ident, $cut:ident, [$($od:tt)*], [$($sd:tt)*],
        [($($l:literal)?) $s:literal take($n:expr)] $($rest:tt)*
    ) => {
        $crate::__xform_internal!(@resume_iter $self, $done, $cut, [$($od)*], [$($sd)* s], $($rest)*)
    };
    (
        @resume_iter $self:ident, $done:ident, $cut:ident, [$($od:tt)*], [$($sd:tt)*],
        [($($l:literal)?) $s:literal skip($n:expr)] $($rest:tt)*
    ) => {
        $crate::__xform_internal!(@resume_iter $self, $done, $cut, [$($od)*], [$($sd)* s], $($rest)*)
    };
    (
        @resume_iter $self:ident, $done:ident, $cut:ident, [$($od:tt)*], [$($sd:tt)*],
        [($($l:literal)?) $s:literal take_while($f:expr)] $($rest:tt)*
    ) => {
        $crate::__xform_internal!(@resume_iter $self, $done, $cut, [$($od)* o], [$($sd)* s], $($rest)*)
    };
    (
        @resume_iter $self:ident, $done:ident, $cut:ident, [$($od:tt)*], [$($sd:tt)*],
        [($($l:literal)?) $s:literal skip_while($f:expr)] $($rest:tt)*
    ) => {
        $crate::__xform_internal!(@resume_iter $self, $done, $cut, [$($od)* o], [$($sd)* s], $($rest)*)
    };
    (
        @resume_iter $self:ident, $done:ident, $cut:ident, [$($od:tt)*], [$($sd:tt)*],
        [($($l:literal)?) $s:literal enumerate()] $($rest:tt)*
    ) => {
        $crate::__xform_internal!(@resume_iter $self, $done, $cut, [$($od)*], [$($sd)* s], $($rest)*)
    };
    (
        @resume_iter $self:ident, $done:ident, $cut:ident, [$($od:tt)*], [$($sd:tt)*],
        [($($l:literal)?) $s:literal dedup()] $($rest:tt)*
    ) => {
        $crate::__xform_internal!(@resume_iter $self, $done, $cut, [$($od)*], [$($sd)* s], $($rest)*)
    };
    (
        @resume_iter $self:ident, $done:ident, $cut:ident, [$($od:tt)*], [$($sd:tt)*],
        [($($l:literal)?) $s:literal scan($init:expr, $f:expr)] $($rest:tt)*
    ) => {
        $crate::__xform_internal!(@resume_iter $self, $done, $cut, [$($od)* o], [$($sd)* s], $($rest)*)
    };
    (
        @resume_iter $self:ident, $done:ident, $cut:ident, [$($od:tt)*], [$($sd:tt)*],
        [($($l:literal)?) $s:literal reduce($init:expr, $f:expr)] $($rest:tt)*
    ) => {
        $crate::__xform_internal!(@resume_iter $self, $done, $cut, [$($od)* o], [$($sd)* s], $($rest)*)
    };
    (
        @resume_iter $self:ident, $done:ident, $cut:ident, [$($od:tt)*], [$($sd:tt)*],
        [($($l:literal)?) $s:literal chunk($n:expr)] $($rest:tt)*
    ) => {
        $crate::__xform_internal!(@resume_iter $self, $done, $cut, [$($od)* o], [$($sd)* s], $($rest)*)
    };
    (
        @resume_iter $self:ident, $done:ident, $cut:ident, [$($od:tt)*], [$($sd:tt)*],
        [($($l:literal)?) $s:literal batch($n:expr)] $($rest:tt)*
    ) => {
        $crate::__xform_internal!(@resume_iter $self, $done, $cut, [$($od)* o], [$($sd)* s], $($rest)*)
    };

    // `@drain_flat_slot`: steps the active sub-iterator in `$sd` until one output item/error is ready or exhausted
    (@drain_flat_slot $self:ident, $done:ident, $cut:ident, [$($od:tt)*], [$($sd:tt)*], $($rest:tt)*) => {{
        let mut __out = ::core::option::Option::None;
        while !$done && !$cut {
            let __next_sub = match $crate::__xform_internal!(@slot $self.0.state, [$($sd)*]).as_mut() {
                ::core::option::Option::Some(__it) => ::core::iter::Iterator::next(__it),
                ::core::option::Option::None => break,
            };
            if let ::core::option::Option::Some(__sub_val) = __next_sub {
                let __step_out = $crate::__xform_internal!(
                    @step_iter $self, __sub_val, $done, $cut, [$($od)*], [$($sd)* s], $($rest)*
                );
                if $cut {
                    $crate::__xform_internal!(@slot $self.0.state, [$($sd)*]) = ::core::option::Option::None;
                }
                if let ::core::option::Option::Some(__res) = __step_out {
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
    (@step_iter $self:ident, $val:ident, $done:ident, $cut:ident, [$($od:tt)*], [$($sd:tt)*],) => {
        ::core::option::Option::Some(::core::result::Result::Ok($val))
    };
    (
        @step_iter $self:ident, $val:ident, $done:ident, $cut:ident,
        [$($od:tt)*], [$($sd:tt)*], [($($l:literal)?) $s:literal map($f:expr)] $($rest:tt)*
    ) => {{
        $crate::__xform_internal!(@trace_stage ($($l)?) $s);
        let $val = ($crate::__xform_internal!(@slot $self.0.ops, [$($od)*]))($val);
        $crate::__xform_internal!(@step_iter $self, $val, $done, $cut, [$($od)* o], [$($sd)*], $($rest)*)
    }};
    (
        @step_iter $self:ident, $val:ident, $done:ident, $cut:ident,
        [$($od:tt)*], [$($sd:tt)*], [($($l:literal)?) $s:literal filter($f:expr)] $($rest:tt)*
    ) => {{
        $crate::__xform_internal!(@trace_stage ($($l)?) $s);
        if ($crate::__xform_internal!(@slot $self.0.ops, [$($od)*]))(&$val) {
            $crate::__xform_internal!(@step_iter $self, $val, $done, $cut, [$($od)* o], [$($sd)*], $($rest)*)
        } else {
            ::core::option::Option::None
        }
    }};
    (
        @step_iter $self:ident, $val:ident, $done:ident, $cut:ident,
        [$($od:tt)*], [$($sd:tt)*], [($($l:literal)?) $s:literal filter_map($f:expr)] $($rest:tt)*
    ) => {{
        $crate::__xform_internal!(@trace_stage ($($l)?) $s);
        if let ::core::option::Option::Some($val) =
            ($crate::__xform_internal!(@slot $self.0.ops, [$($od)*]))($val)
        {
            $crate::__xform_internal!(@step_iter $self, $val, $done, $cut, [$($od)* o], [$($sd)*], $($rest)*)
        } else {
            ::core::option::Option::None
        }
    }};
    (
        @step_iter $self:ident, $val:ident, $done:ident, $cut:ident,
        [$($od:tt)*], [$($sd:tt)*], [($($l:literal)?) $s:literal inspect($f:expr)] $($rest:tt)*
    ) => {{
        $crate::__xform_internal!(@trace_stage ($($l)?) $s);
        ($crate::__xform_internal!(@slot $self.0.ops, [$($od)*]))(&$val);
        $crate::__xform_internal!(@step_iter $self, $val, $done, $cut, [$($od)* o], [$($sd)*], $($rest)*)
    }};
    (
        @step_iter $self:ident, $val:ident, $done:ident, $cut:ident,
        [$($od:tt)*], [$($sd:tt)*], [($($l:literal)?) $s:literal try_map($f:expr)] $($rest:tt)*
    ) => {{
        $crate::__xform_internal!(@trace_stage ($($l)?) $s);
        match ($crate::__xform_internal!(@slot $self.0.ops, [$($od)*]))($val) {
            ::core::result::Result::Ok($val) => {
                $crate::__xform_internal!(@step_iter $self, $val, $done, $cut, [$($od)* o], [$($sd)*], $($rest)*)
            }
            ::core::result::Result::Err(__err) => {
                $crate::__xform_internal!(@trace_error ($($l)?) $s);
                $done = true;
                ::core::option::Option::Some(::core::result::Result::Err(__err))
            }
        }
    }};
    (
        @step_iter $self:ident, $val:ident, $done:ident, $cut:ident,
        [$($od:tt)*], [$($sd:tt)*], [($($l:literal)?) $s:literal try_filter($f:expr)] $($rest:tt)*
    ) => {{
        $crate::__xform_internal!(@trace_stage ($($l)?) $s);
        match ($crate::__xform_internal!(@slot $self.0.ops, [$($od)*]))(&$val) {
            ::core::result::Result::Ok(true) => {
                $crate::__xform_internal!(@step_iter $self, $val, $done, $cut, [$($od)* o], [$($sd)*], $($rest)*)
            }
            ::core::result::Result::Ok(false) => ::core::option::Option::None,
            ::core::result::Result::Err(__err) => {
                $crate::__xform_internal!(@trace_error ($($l)?) $s);
                $done = true;
                ::core::option::Option::Some(::core::result::Result::Err(__err))
            }
        }
    }};
    (
        @step_iter $self:ident, $val:ident, $done:ident, $cut:ident,
        [$($od:tt)*], [$($sd:tt)*], [($($l:literal)?) $s:literal flat_map($f:expr)] $($rest:tt)*
    ) => {{
        $crate::__xform_internal!(@trace_stage ($($l)?) $s);
        let __sub_iter = ::core::iter::IntoIterator::into_iter(
            ($crate::__xform_internal!(@slot $self.0.ops, [$($od)*]))($val),
        );
        $crate::__xform_internal!(@slot $self.0.state, [$($sd)*]) =
            ::core::option::Option::Some(__sub_iter);
        $crate::__xform_internal!(
            @drain_flat_slot $self, $done, $cut, [$($od)* o], [$($sd)*], $($rest)*
        )
    }};
    (
        @step_iter $self:ident, $val:ident, $done:ident, $cut:ident,
        [$($od:tt)*], [$($sd:tt)*], [($($l:literal)?) $s:literal flatten()] $($rest:tt)*
    ) => {{
        $crate::__xform_internal!(@trace_stage ($($l)?) $s);
        let __sub_iter = ::core::iter::IntoIterator::into_iter($val);
        $crate::__xform_internal!(@slot $self.0.state, [$($sd)*]) =
            ::core::option::Option::Some(__sub_iter);
        $crate::__xform_internal!(
            @drain_flat_slot $self, $done, $cut, [$($od)*], [$($sd)*], $($rest)*
        )
    }};
    (
        @step_iter $self:ident, $val:ident, $done:ident, $cut:ident,
        [$($od:tt)*], [$($sd:tt)*], [($($l:literal)?) $s:literal take($n:expr)] $($rest:tt)*
    ) => {{
        $crate::__xform_internal!(@trace_stage ($($l)?) $s);
        let __rem = &mut ($crate::__xform_internal!(@slot $self.0.state, [$($sd)*]));
        if *__rem == 0 {
            $cut = true;
            ::core::option::Option::None
        } else {
            *__rem -= 1;
            let __exhausted = *__rem == 0;
            let __down = $crate::__xform_internal!(
                @step_iter $self, $val, $done, $cut, [$($od)*], [$($sd)* s], $($rest)*
            );
            if __exhausted {
                $cut = true;
            }
            __down
        }
    }};
    (
        @step_iter $self:ident, $val:ident, $done:ident, $cut:ident,
        [$($od:tt)*], [$($sd:tt)*], [($($l:literal)?) $s:literal skip($n:expr)] $($rest:tt)*
    ) => {{
        $crate::__xform_internal!(@trace_stage ($($l)?) $s);
        let __rem = &mut ($crate::__xform_internal!(@slot $self.0.state, [$($sd)*]));
        if *__rem > 0 {
            *__rem -= 1;
            ::core::option::Option::None
        } else {
            $crate::__xform_internal!(@step_iter $self, $val, $done, $cut, [$($od)*], [$($sd)* s], $($rest)*)
        }
    }};
    (
        @step_iter $self:ident, $val:ident, $done:ident, $cut:ident,
        [$($od:tt)*], [$($sd:tt)*], [($($l:literal)?) $s:literal take_while($f:expr)] $($rest:tt)*
    ) => {{
        $crate::__xform_internal!(@trace_stage ($($l)?) $s);
        if !($crate::__xform_internal!(@slot $self.0.state, [$($sd)*])) {
            $cut = true;
            ::core::option::Option::None
        } else if !($crate::__xform_internal!(@slot $self.0.ops, [$($od)*]))(&$val) {
            $crate::__xform_internal!(@slot $self.0.state, [$($sd)*]) = false;
            $cut = true;
            ::core::option::Option::None
        } else {
            $crate::__xform_internal!(@step_iter $self, $val, $done, $cut, [$($od)* o], [$($sd)* s], $($rest)*)
        }
    }};
    (
        @step_iter $self:ident, $val:ident, $done:ident, $cut:ident,
        [$($od:tt)*], [$($sd:tt)*], [($($l:literal)?) $s:literal skip_while($f:expr)] $($rest:tt)*
    ) => {{
        $crate::__xform_internal!(@trace_stage ($($l)?) $s);
        let __skip = if $crate::__xform_internal!(@slot $self.0.state, [$($sd)*]) {
            if ($crate::__xform_internal!(@slot $self.0.ops, [$($od)*]))(&$val) {
                true
            } else {
                $crate::__xform_internal!(@slot $self.0.state, [$($sd)*]) = false;
                false
            }
        } else {
            false
        };
        if __skip {
            ::core::option::Option::None
        } else {
            $crate::__xform_internal!(@step_iter $self, $val, $done, $cut, [$($od)* o], [$($sd)* s], $($rest)*)
        }
    }};
    (
        @step_iter $self:ident, $val:ident, $done:ident, $cut:ident,
        [$($od:tt)*], [$($sd:tt)*], [($($l:literal)?) $s:literal enumerate()] $($rest:tt)*
    ) => {{
        $crate::__xform_internal!(@trace_stage ($($l)?) $s);
        let __counter = &mut ($crate::__xform_internal!(@slot $self.0.state, [$($sd)*]));
        let __idx = *__counter;
        *__counter += 1;
        let $val = (__idx, $val);
        $crate::__xform_internal!(@step_iter $self, $val, $done, $cut, [$($od)*], [$($sd)* s], $($rest)*)
    }};
    (
        @step_iter $self:ident, $val:ident, $done:ident, $cut:ident,
        [$($od:tt)*], [$($sd:tt)*], [($($l:literal)?) $s:literal dedup()] $($rest:tt)*
    ) => {{
        $crate::__xform_internal!(@trace_stage ($($l)?) $s);
        let __is_dup = {
            let __last = &mut ($crate::__xform_internal!(@slot $self.0.state, [$($sd)*]));
            let __dup = match __last.as_ref() {
                ::core::option::Option::Some(__prev) => *__prev == $val,
                ::core::option::Option::None => false,
            };
            if !__dup {
                *__last = ::core::option::Option::Some(::core::clone::Clone::clone(&$val));
            }
            __dup
        };
        if __is_dup {
            ::core::option::Option::None
        } else {
            $crate::__xform_internal!(@step_iter $self, $val, $done, $cut, [$($od)*], [$($sd)* s], $($rest)*)
        }
    }};
    (
        @step_iter $self:ident, $val:ident, $done:ident, $cut:ident,
        [$($od:tt)*], [$($sd:tt)*], [($($l:literal)?) $s:literal scan($init:expr, $f:expr)] $($rest:tt)*
    ) => {{
        $crate::__xform_internal!(@trace_stage ($($l)?) $s);
        let $val = ($crate::__xform_internal!(@slot $self.0.ops, [$($od)*]))(
            &mut ($crate::__xform_internal!(@slot $self.0.state, [$($sd)*])),
            $val,
        );
        $crate::__xform_internal!(@step_iter $self, $val, $done, $cut, [$($od)* o], [$($sd)* s], $($rest)*)
    }};
    (
        @step_iter $self:ident, $val:ident, $done:ident, $cut:ident,
        [$($od:tt)*], [$($sd:tt)*], [($($l:literal)?) $s:literal reduce($init:expr, $f:expr)] $($rest:tt)*
    ) => {{
        $crate::__xform_internal!(@trace_stage ($($l)?) $s);
        if let ::core::option::Option::Some(__acc) =
            ($crate::__xform_internal!(@slot $self.0.state, [$($sd)*])).as_mut()
        {
            ($crate::__xform_internal!(@slot $self.0.ops, [$($od)*]))(__acc, $val);
        }
        ::core::option::Option::None
    }};
    (
        @step_iter $self:ident, $val:ident, $done:ident, $cut:ident,
        [$($od:tt)*], [$($sd:tt)*], [($($l:literal)?) $s:literal chunk($n:expr)] $($rest:tt)*
    ) => {{
        $crate::__xform_internal!(@trace_stage ($($l)?) $s);
        let __n: usize = $crate::__xform_internal!(@slot $self.0.ops, [$($od)*]);
        let __emit_chunk = match ($crate::__xform_internal!(@slot $self.0.state, [$($sd)*])).as_mut() {
            ::core::option::Option::Some(__buf) => {
                if __buf.is_empty() && __buf.capacity() < __n {
                    __buf.reserve(__n);
                }
                __buf.push($val);
                if __buf.len() >= __n {
                    ::core::option::Option::Some(::core::mem::take(__buf))
                } else {
                    ::core::option::Option::None
                }
            }
            ::core::option::Option::None => ::core::option::Option::None,
        };
        if let ::core::option::Option::Some($val) = __emit_chunk {
            $crate::__xform_internal!(@step_iter $self, $val, $done, $cut, [$($od)* o], [$($sd)* s], $($rest)*)
        } else {
            ::core::option::Option::None
        }
    }};
    (
        @step_iter $self:ident, $val:ident, $done:ident, $cut:ident,
        [$($od:tt)*], [$($sd:tt)*], [($($l:literal)?) $s:literal batch($n:expr)] $($rest:tt)*
    ) => {{
        $crate::__xform_internal!(@trace_stage ($($l)?) $s);
        let __n: usize = $crate::__xform_internal!(@slot $self.0.ops, [$($od)*]);
        let __emit_batch = {
            let __buf = &mut ($crate::__xform_internal!(@slot $self.0.state, [$($sd)*]));
            if __buf.is_empty() && __buf.capacity() < __n {
                __buf.reserve(__n);
            }
            __buf.push($val);
            if __buf.len() >= __n {
                ::core::option::Option::Some(::core::mem::take(__buf))
            } else {
                ::core::option::Option::None
            }
        };
        if let ::core::option::Option::Some($val) = __emit_batch {
            $crate::__xform_internal!(@step_iter $self, $val, $done, $cut, [$($od)* o], [$($sd)* s], $($rest)*)
        } else {
            ::core::option::Option::None
        }
    }};

    // `@flush_iter`: flushes the earliest un-flushed buffering stage (`chunk` or `reduce`) one step at a time,
    // allowing `@resume_iter` in the outer loop to drain any downstream `flat_map` expansion before the next
    // buffering stage flushes.
    (@flush_iter $self:ident, $done:ident, $cut:ident, $progressed:ident, [$($od:tt)*], [$($sd:tt)*],) => {
        ::core::option::Option::None
    };
    (
        @flush_iter $self:ident, $done:ident, $cut:ident, $progressed:ident, [$($od:tt)*], [$($sd:tt)*],
        [($($l:literal)?) $s:literal chunk($n:expr)] $($rest:tt)*
    ) => {{
        if let ::core::option::Option::Some(__buf) =
            ($crate::__xform_internal!(@slot $self.0.state, [$($sd)*])).take()
        {
            $progressed = true;
            if __buf.is_empty() {
                ::core::option::Option::None
            } else {
                $crate::__xform_internal!(
                    @step_iter $self, __buf, $done, $cut, [$($od)* o], [$($sd)* s], $($rest)*
                )
            }
        } else {
            $crate::__xform_internal!(
                @flush_iter $self, $done, $cut, $progressed, [$($od)* o], [$($sd)* s], $($rest)*
            )
        }
    }};
    (
        @flush_iter $self:ident, $done:ident, $cut:ident, $progressed:ident, [$($od:tt)*], [$($sd:tt)*],
        [($($l:literal)?) $s:literal reduce($init:expr, $f:expr)] $($rest:tt)*
    ) => {{
        if let ::core::option::Option::Some(__acc) =
            ($crate::__xform_internal!(@slot $self.0.state, [$($sd)*])).take()
        {
            $progressed = true;
            $crate::__xform_internal!(
                @step_iter $self, __acc, $done, $cut, [$($od)* o], [$($sd)* s], $($rest)*
            )
        } else {
            $crate::__xform_internal!(
                @flush_iter $self, $done, $cut, $progressed, [$($od)* o], [$($sd)* s], $($rest)*
            )
        }
    }};
    (
        @flush_iter $self:ident, $done:ident, $cut:ident, $progressed:ident, [$($od:tt)*], [$($sd:tt)*],
        [($($l:literal)?) $s:literal batch($n:expr)] $($rest:tt)*
    ) => {{
        ($crate::__xform_internal!(@slot $self.0.state, [$($sd)*])).clear();
        $crate::__xform_internal!(
            @flush_iter $self, $done, $cut, $progressed, [$($od)* o], [$($sd)* s], $($rest)*
        )
    }};
    (
        @flush_iter $self:ident, $done:ident, $cut:ident, $progressed:ident, [$($od:tt)*], [$($sd:tt)*],
        [($($l:literal)?) $s:literal map($f:expr)] $($rest:tt)*
    ) => {
        $crate::__xform_internal!(@flush_iter $self, $done, $cut, $progressed, [$($od)* o], [$($sd)*], $($rest)*)
    };
    (
        @flush_iter $self:ident, $done:ident, $cut:ident, $progressed:ident, [$($od:tt)*], [$($sd:tt)*],
        [($($l:literal)?) $s:literal filter($f:expr)] $($rest:tt)*
    ) => {
        $crate::__xform_internal!(@flush_iter $self, $done, $cut, $progressed, [$($od)* o], [$($sd)*], $($rest)*)
    };
    (
        @flush_iter $self:ident, $done:ident, $cut:ident, $progressed:ident, [$($od:tt)*], [$($sd:tt)*],
        [($($l:literal)?) $s:literal filter_map($f:expr)] $($rest:tt)*
    ) => {
        $crate::__xform_internal!(@flush_iter $self, $done, $cut, $progressed, [$($od)* o], [$($sd)*], $($rest)*)
    };
    (
        @flush_iter $self:ident, $done:ident, $cut:ident, $progressed:ident, [$($od:tt)*], [$($sd:tt)*],
        [($($l:literal)?) $s:literal inspect($f:expr)] $($rest:tt)*
    ) => {
        $crate::__xform_internal!(@flush_iter $self, $done, $cut, $progressed, [$($od)* o], [$($sd)*], $($rest)*)
    };
    (
        @flush_iter $self:ident, $done:ident, $cut:ident, $progressed:ident, [$($od:tt)*], [$($sd:tt)*],
        [($($l:literal)?) $s:literal try_map($f:expr)] $($rest:tt)*
    ) => {
        $crate::__xform_internal!(@flush_iter $self, $done, $cut, $progressed, [$($od)* o], [$($sd)*], $($rest)*)
    };
    (
        @flush_iter $self:ident, $done:ident, $cut:ident, $progressed:ident, [$($od:tt)*], [$($sd:tt)*],
        [($($l:literal)?) $s:literal try_filter($f:expr)] $($rest:tt)*
    ) => {
        $crate::__xform_internal!(@flush_iter $self, $done, $cut, $progressed, [$($od)* o], [$($sd)*], $($rest)*)
    };
    (
        @flush_iter $self:ident, $done:ident, $cut:ident, $progressed:ident, [$($od:tt)*], [$($sd:tt)*],
        [($($l:literal)?) $s:literal flat_map($f:expr)] $($rest:tt)*
    ) => {
        $crate::__xform_internal!(@flush_iter $self, $done, $cut, $progressed, [$($od)* o], [$($sd)* s], $($rest)*)
    };
    (
        @flush_iter $self:ident, $done:ident, $cut:ident, $progressed:ident, [$($od:tt)*], [$($sd:tt)*],
        [($($l:literal)?) $s:literal flatten()] $($rest:tt)*
    ) => {
        $crate::__xform_internal!(@flush_iter $self, $done, $cut, $progressed, [$($od)*], [$($sd)* s], $($rest)*)
    };
    (
        @flush_iter $self:ident, $done:ident, $cut:ident, $progressed:ident, [$($od:tt)*], [$($sd:tt)*],
        [($($l:literal)?) $s:literal take($n:expr)] $($rest:tt)*
    ) => {
        $crate::__xform_internal!(@flush_iter $self, $done, $cut, $progressed, [$($od)*], [$($sd)* s], $($rest)*)
    };
    (
        @flush_iter $self:ident, $done:ident, $cut:ident, $progressed:ident, [$($od:tt)*], [$($sd:tt)*],
        [($($l:literal)?) $s:literal skip($n:expr)] $($rest:tt)*
    ) => {
        $crate::__xform_internal!(@flush_iter $self, $done, $cut, $progressed, [$($od)*], [$($sd)* s], $($rest)*)
    };
    (
        @flush_iter $self:ident, $done:ident, $cut:ident, $progressed:ident, [$($od:tt)*], [$($sd:tt)*],
        [($($l:literal)?) $s:literal take_while($f:expr)] $($rest:tt)*
    ) => {
        $crate::__xform_internal!(@flush_iter $self, $done, $cut, $progressed, [$($od)* o], [$($sd)* s], $($rest)*)
    };
    (
        @flush_iter $self:ident, $done:ident, $cut:ident, $progressed:ident, [$($od:tt)*], [$($sd:tt)*],
        [($($l:literal)?) $s:literal skip_while($f:expr)] $($rest:tt)*
    ) => {
        $crate::__xform_internal!(@flush_iter $self, $done, $cut, $progressed, [$($od)* o], [$($sd)* s], $($rest)*)
    };
    (
        @flush_iter $self:ident, $done:ident, $cut:ident, $progressed:ident, [$($od:tt)*], [$($sd:tt)*],
        [($($l:literal)?) $s:literal enumerate()] $($rest:tt)*
    ) => {
        $crate::__xform_internal!(@flush_iter $self, $done, $cut, $progressed, [$($od)*], [$($sd)* s], $($rest)*)
    };
    (
        @flush_iter $self:ident, $done:ident, $cut:ident, $progressed:ident, [$($od:tt)*], [$($sd:tt)*],
        [($($l:literal)?) $s:literal dedup()] $($rest:tt)*
    ) => {
        $crate::__xform_internal!(@flush_iter $self, $done, $cut, $progressed, [$($od)*], [$($sd)* s], $($rest)*)
    };
    (
        @flush_iter $self:ident, $done:ident, $cut:ident, $progressed:ident, [$($od:tt)*], [$($sd:tt)*],
        [($($l:literal)?) $s:literal scan($init:expr, $f:expr)] $($rest:tt)*
    ) => {
        $crate::__xform_internal!(@flush_iter $self, $done, $cut, $progressed, [$($od)* o], [$($sd)* s], $($rest)*)
    };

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
                    let mut __flow = $crate::StepFlow::Continue;
                    '__item: {
                        $crate::__xform_internal!(
                            @emit_async self, __val, '__item, __flow, (closure_sink __on_item), [], [], $($stages)*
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
                    $crate::__xform_internal!(
                        @flush_async self, (closure_sink __on_item), [], [], $($stages)*
                    );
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
                        $crate::__xform_internal!(
                            @emit_async self, __val, '__item, __flow, (trait_sink __sink), [], [], $($stages)*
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
                    $crate::__xform_internal!(
                        @flush_async self, (trait_sink __sink), [], [], $($stages)*
                    );
                    ::core::result::Result::Ok($crate::StepFlow::Continue)
                }
            }

            #[cfg(feature = "std")]
            #[inline]
            fn next_deadline(&self) -> ::core::option::Option<::std::time::Instant> {
                let mut __min: ::core::option::Option<::std::time::Instant> =
                    ::core::option::Option::None;
                $crate::__xform_internal!(
                    @next_deadline self, __min, [], [], $($stages)*
                );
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
                    $crate::__xform_internal!(
                        @poll_timeout_async self, __now, (closure_sink __on_item), [], [], $($stages)*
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
                    $crate::__xform_internal!(
                        @poll_timeout_async self, __now, (trait_sink __sink), [], [], $($stages)*
                    );
                    ::core::result::Result::Ok($crate::StepFlow::Continue)
                }
            }
        }
    };

    // `@emit_async` stages
    (@emit_async $self:ident, $val:ident, $lbl:lifetime, $flow:ident, (closure_sink $sink:ident), [$($od:tt)*], [$($sd:tt)*],) => {
        let __sink_flow = {
            let __fut = ($sink)($val);
            __fut
        }.await?;
        if let ::core::ops::ControlFlow::Break(()) = __sink_flow {
            $flow = $crate::StepFlow::SinkClosed;
            break $lbl;
        }
    };
    (@emit_async $self:ident, $val:ident, $lbl:lifetime, $flow:ident, (trait_sink $sink:ident), [$($od:tt)*], [$($sd:tt)*],) => {
        let __sink_flow = $crate::__private::AsyncSink::emit($sink, $val).await?;
        if let ::core::ops::ControlFlow::Break(()) = __sink_flow {
            $flow = $crate::StepFlow::SinkClosed;
            break $lbl;
        }
    };
    (
        @emit_async $self:ident, $val:ident, $lbl:lifetime, $flow:ident, $sink:tt,
        [$($od:tt)*], [$($sd:tt)*], [($($l:literal)?) $s:literal map($f:expr)] $($rest:tt)*
    ) => {
        $crate::__xform_internal!(@trace_stage ($($l)?) $s);
        let $val = ($crate::__xform_internal!(@slot $self.0.ops, [$($od)*]))($val);
        $crate::__xform_internal!(@emit_async $self, $val, $lbl, $flow, $sink, [$($od)* o], [$($sd)*], $($rest)*);
    };
    (
        @emit_async $self:ident, $val:ident, $lbl:lifetime, $flow:ident, $sink:tt,
        [$($od:tt)*], [$($sd:tt)*], [($($l:literal)?) $s:literal filter($f:expr)] $($rest:tt)*
    ) => {
        $crate::__xform_internal!(@trace_stage ($($l)?) $s);
        let __keep = ($crate::__xform_internal!(@slot $self.0.ops, [$($od)*]))(&$val);
        if !__keep {
            break $lbl;
        }
        $crate::__xform_internal!(@emit_async $self, $val, $lbl, $flow, $sink, [$($od)* o], [$($sd)*], $($rest)*);
    };
    (
        @emit_async $self:ident, $val:ident, $lbl:lifetime, $flow:ident, $sink:tt,
        [$($od:tt)*], [$($sd:tt)*], [($($l:literal)?) $s:literal filter_map($f:expr)] $($rest:tt)*
    ) => {
        $crate::__xform_internal!(@trace_stage ($($l)?) $s);
        let __opt = ($crate::__xform_internal!(@slot $self.0.ops, [$($od)*]))($val);
        let ::core::option::Option::Some($val) = __opt else {
            break $lbl;
        };
        $crate::__xform_internal!(@emit_async $self, $val, $lbl, $flow, $sink, [$($od)* o], [$($sd)*], $($rest)*);
    };
    (
        @emit_async $self:ident, $val:ident, $lbl:lifetime, $flow:ident, $sink:tt,
        [$($od:tt)*], [$($sd:tt)*], [($($l:literal)?) $s:literal inspect($f:expr)] $($rest:tt)*
    ) => {
        $crate::__xform_internal!(@trace_stage ($($l)?) $s);
        ($crate::__xform_internal!(@slot $self.0.ops, [$($od)*]))(&$val);
        $crate::__xform_internal!(@emit_async $self, $val, $lbl, $flow, $sink, [$($od)* o], [$($sd)*], $($rest)*);
    };
    (
        @emit_async $self:ident, $val:ident, $lbl:lifetime, $flow:ident, $sink:tt,
        [$($od:tt)*], [$($sd:tt)*], [($($l:literal)?) $s:literal try_map($f:expr)] $($rest:tt)*
    ) => {
        $crate::__xform_internal!(@trace_stage ($($l)?) $s);
        let $val = match ($crate::__xform_internal!(@slot $self.0.ops, [$($od)*]))($val) {
            ::core::result::Result::Ok(__ok) => __ok,
            ::core::result::Result::Err(__err) => {
                $crate::__xform_internal!(@trace_error ($($l)?) $s);
                return ::core::result::Result::Err(__err);
            }
        };
        $crate::__xform_internal!(@emit_async $self, $val, $lbl, $flow, $sink, [$($od)* o], [$($sd)*], $($rest)*);
    };
    (
        @emit_async $self:ident, $val:ident, $lbl:lifetime, $flow:ident, $sink:tt,
        [$($od:tt)*], [$($sd:tt)*], [($($l:literal)?) $s:literal try_filter($f:expr)] $($rest:tt)*
    ) => {
        $crate::__xform_internal!(@trace_stage ($($l)?) $s);
        let __keep = match ($crate::__xform_internal!(@slot $self.0.ops, [$($od)*]))(&$val) {
            ::core::result::Result::Ok(__ok) => __ok,
            ::core::result::Result::Err(__err) => {
                $crate::__xform_internal!(@trace_error ($($l)?) $s);
                return ::core::result::Result::Err(__err);
            }
        };
        if !__keep {
            break $lbl;
        }
        $crate::__xform_internal!(@emit_async $self, $val, $lbl, $flow, $sink, [$($od)* o], [$($sd)*], $($rest)*);
    };
    (
        @emit_async $self:ident, $val:ident, $lbl:lifetime, $flow:ident, $sink:tt,
        [$($od:tt)*], [$($sd:tt)*], [($($l:literal)?) $s:literal flat_map($f:expr)] $($rest:tt)*
    ) => {
        $crate::__xform_internal!(@trace_stage ($($l)?) $s);
        let __iter = ::core::iter::IntoIterator::into_iter(
            ($crate::__xform_internal!(@slot $self.0.ops, [$($od)*]))($val),
        );
        for __sub in __iter {
            '__sub_item: {
                let $val = __sub;
                $crate::__xform_internal!(
                    @emit_async $self, $val, '__sub_item, $flow, $sink, [$($od)* o], [$($sd)* s], $($rest)*
                );
            }
            if !::core::matches!($flow, $crate::StepFlow::Continue) {
                break $lbl;
            }
        }
    };
    (
        @emit_async $self:ident, $val:ident, $lbl:lifetime, $flow:ident, $sink:tt,
        [$($od:tt)*], [$($sd:tt)*], [($($l:literal)?) $s:literal flatten()] $($rest:tt)*
    ) => {
        $crate::__xform_internal!(@trace_stage ($($l)?) $s);
        let __iter = ::core::iter::IntoIterator::into_iter($val);
        for __sub in __iter {
            '__sub_item: {
                let $val = __sub;
                $crate::__xform_internal!(
                    @emit_async $self, $val, '__sub_item, $flow, $sink, [$($od)*], [$($sd)* s], $($rest)*
                );
            }
            if !::core::matches!($flow, $crate::StepFlow::Continue) {
                break $lbl;
            }
        }
    };
    (
        @emit_async $self:ident, $val:ident, $lbl:lifetime, $flow:ident, $sink:tt,
        [$($od:tt)*], [$($sd:tt)*], [($($l:literal)?) $s:literal take($n:expr)] $($rest:tt)*
    ) => {
        $crate::__xform_internal!(@trace_stage ($($l)?) $s);
        let __exhausted = {
            let __rem = &mut ($crate::__xform_internal!(@slot $self.0.state, [$($sd)*]));
            if *__rem == 0 {
                $flow = $crate::StepFlow::SourceDone;
                break $lbl;
            }
            *__rem -= 1;
            *__rem == 0
        };
        '__take_sub: {
            $crate::__xform_internal!(
                @emit_async $self, $val, '__take_sub, $flow, $sink, [$($od)*], [$($sd)* s], $($rest)*
            );
        }
        if ::core::matches!($flow, $crate::StepFlow::Continue) && __exhausted {
            $flow = $crate::StepFlow::SourceDone;
        }
        if !::core::matches!($flow, $crate::StepFlow::Continue) {
            break $lbl;
        }
    };
    (
        @emit_async $self:ident, $val:ident, $lbl:lifetime, $flow:ident, $sink:tt,
        [$($od:tt)*], [$($sd:tt)*], [($($l:literal)?) $s:literal skip($n:expr)] $($rest:tt)*
    ) => {
        $crate::__xform_internal!(@trace_stage ($($l)?) $s);
        {
            let __rem = &mut ($crate::__xform_internal!(@slot $self.0.state, [$($sd)*]));
            if *__rem > 0 {
                *__rem -= 1;
                break $lbl;
            }
        }
        $crate::__xform_internal!(@emit_async $self, $val, $lbl, $flow, $sink, [$($od)*], [$($sd)* s], $($rest)*);
    };
    (
        @emit_async $self:ident, $val:ident, $lbl:lifetime, $flow:ident, $sink:tt,
        [$($od:tt)*], [$($sd:tt)*], [($($l:literal)?) $s:literal take_while($f:expr)] $($rest:tt)*
    ) => {
        $crate::__xform_internal!(@trace_stage ($($l)?) $s);
        {
            if !($crate::__xform_internal!(@slot $self.0.state, [$($sd)*])) {
                $flow = $crate::StepFlow::SourceDone;
                break $lbl;
            }
            let __keep = ($crate::__xform_internal!(@slot $self.0.ops, [$($od)*]))(&$val);
            if !__keep {
                $crate::__xform_internal!(@slot $self.0.state, [$($sd)*]) = false;
                $flow = $crate::StepFlow::SourceDone;
                break $lbl;
            }
        }
        $crate::__xform_internal!(@emit_async $self, $val, $lbl, $flow, $sink, [$($od)* o], [$($sd)* s], $($rest)*);
    };
    (
        @emit_async $self:ident, $val:ident, $lbl:lifetime, $flow:ident, $sink:tt,
        [$($od:tt)*], [$($sd:tt)*], [($($l:literal)?) $s:literal skip_while($f:expr)] $($rest:tt)*
    ) => {
        $crate::__xform_internal!(@trace_stage ($($l)?) $s);
        {
            if $crate::__xform_internal!(@slot $self.0.state, [$($sd)*]) {
                let __skip = ($crate::__xform_internal!(@slot $self.0.ops, [$($od)*]))(&$val);
                if __skip {
                    break $lbl;
                }
                $crate::__xform_internal!(@slot $self.0.state, [$($sd)*]) = false;
            }
        }
        $crate::__xform_internal!(@emit_async $self, $val, $lbl, $flow, $sink, [$($od)* o], [$($sd)* s], $($rest)*);
    };
    (
        @emit_async $self:ident, $val:ident, $lbl:lifetime, $flow:ident, $sink:tt,
        [$($od:tt)*], [$($sd:tt)*], [($($l:literal)?) $s:literal enumerate()] $($rest:tt)*
    ) => {
        $crate::__xform_internal!(@trace_stage ($($l)?) $s);
        let $val = {
            let __counter = &mut ($crate::__xform_internal!(@slot $self.0.state, [$($sd)*]));
            let __idx = *__counter;
            *__counter += 1;
            (__idx, $val)
        };
        $crate::__xform_internal!(@emit_async $self, $val, $lbl, $flow, $sink, [$($od)*], [$($sd)* s], $($rest)*);
    };
    (
        @emit_async $self:ident, $val:ident, $lbl:lifetime, $flow:ident, $sink:tt,
        [$($od:tt)*], [$($sd:tt)*], [($($l:literal)?) $s:literal dedup()] $($rest:tt)*
    ) => {
        $crate::__xform_internal!(@trace_stage ($($l)?) $s);
        {
            let __last = &mut ($crate::__xform_internal!(@slot $self.0.state, [$($sd)*]));
            if let ::core::option::Option::Some(__prev) = __last.as_ref() {
                if *__prev == $val {
                    break $lbl;
                }
            }
            *__last = ::core::option::Option::Some(::core::clone::Clone::clone(&$val));
        }
        $crate::__xform_internal!(@emit_async $self, $val, $lbl, $flow, $sink, [$($od)*], [$($sd)* s], $($rest)*);
    };
    (
        @emit_async $self:ident, $val:ident, $lbl:lifetime, $flow:ident, $sink:tt,
        [$($od:tt)*], [$($sd:tt)*], [($($l:literal)?) $s:literal scan($init:expr, $f:expr)] $($rest:tt)*
    ) => {
        $crate::__xform_internal!(@trace_stage ($($l)?) $s);
        let $val = ($crate::__xform_internal!(@slot $self.0.ops, [$($od)*]))(
            &mut ($crate::__xform_internal!(@slot $self.0.state, [$($sd)*])),
            $val,
        );
        $crate::__xform_internal!(@emit_async $self, $val, $lbl, $flow, $sink, [$($od)* o], [$($sd)* s], $($rest)*);
    };
    (
        @emit_async $self:ident, $val:ident, $lbl:lifetime, $flow:ident, $sink:tt,
        [$($od:tt)*], [$($sd:tt)*], [($($l:literal)?) $s:literal reduce($init:expr, $f:expr)] $($rest:tt)*
    ) => {
        $crate::__xform_internal!(@trace_stage ($($l)?) $s);
        if let ::core::option::Option::Some(__acc) =
            ($crate::__xform_internal!(@slot $self.0.state, [$($sd)*])).as_mut()
        {
            ($crate::__xform_internal!(@slot $self.0.ops, [$($od)*]))(__acc, $val);
        }
        break $lbl;
    };
    (
        @emit_async $self:ident, $val:ident, $lbl:lifetime, $flow:ident, $sink:tt,
        [$($od:tt)*], [$($sd:tt)*], [($($l:literal)?) $s:literal chunk($n:expr)] $($rest:tt)*
    ) => {
        $crate::__xform_internal!(@trace_stage ($($l)?) $s);
        let __emit_chunk = {
            let __n: usize = $crate::__xform_internal!(@slot $self.0.ops, [$($od)*]);
            match ($crate::__xform_internal!(@slot $self.0.state, [$($sd)*])).as_mut() {
                ::core::option::Option::Some(__buf) => {
                    if __buf.is_empty() && __buf.capacity() < __n {
                        __buf.reserve(__n);
                    }
                    __buf.push($val);
                    if __buf.len() >= __n {
                        ::core::option::Option::Some(::core::mem::take(__buf))
                    } else {
                        ::core::option::Option::None
                    }
                }
                ::core::option::Option::None => ::core::option::Option::None,
            }
        };
        let ::core::option::Option::Some($val) = __emit_chunk else {
            break $lbl;
        };
        $crate::__xform_internal!(@emit_async $self, $val, $lbl, $flow, $sink, [$($od)* o], [$($sd)* s], $($rest)*);
    };
    (
        @emit_async $self:ident, $val:ident, $lbl:lifetime, $flow:ident, $sink:tt,
        [$($od:tt)*], [$($sd:tt)*], [($($l:literal)?) $s:literal batch($n:expr)] $($rest:tt)*
    ) => {
        $crate::__xform_internal!(@trace_stage ($($l)?) $s);
        let __emit_batch = {
            let __n: usize = $crate::__xform_internal!(@slot $self.0.ops, [$($od)*]);
            let __buf = &mut ($crate::__xform_internal!(@slot $self.0.state, [$($sd)*]));
            if __buf.is_empty() && __buf.capacity() < __n {
                __buf.reserve(__n);
            }
            __buf.push($val);
            if __buf.len() >= __n {
                ::core::option::Option::Some(::core::mem::take(__buf))
            } else {
                ::core::option::Option::None
            }
        };
        let ::core::option::Option::Some($val) = __emit_batch else {
            break $lbl;
        };
        $crate::__xform_internal!(@emit_async $self, $val, $lbl, $flow, $sink, [$($od)* o], [$($sd)* s], $($rest)*);
    };
    (
        @emit_async $self:ident, $val:ident, $lbl:lifetime, $flow:ident, $sink:tt,
        [$($od:tt)*], [$($sd:tt)*], [($($l:literal)?) $s:literal chunk_timeout($n:expr, $dur:expr)] $($rest:tt)*
    ) => {
        $crate::__xform_internal!(@trace_stage ($($l)?) $s);
        let __emit_chunk = {
            let __n: usize = $crate::__xform_internal!(@slot $self.0.ops, [$($od)*]);
            let (__opt_buf, __dur, __deadline) =
                &mut ($crate::__xform_internal!(@slot $self.0.state, [$($sd)*]));
            match __opt_buf.as_mut() {
                ::core::option::Option::Some(__buf) => {
                    let __was_empty = __buf.is_empty();
                    if __was_empty && __buf.capacity() < __n {
                        __buf.reserve(__n);
                    }
                    __buf.push($val);
                    if __buf.len() >= __n {
                        *__deadline = ::core::option::Option::None;
                        ::core::option::Option::Some(::core::mem::take(__buf))
                    } else {
                        if __was_empty {
                            *__deadline = ::core::option::Option::Some(
                                $crate::__private::now_instant() + *__dur,
                            );
                        }
                        ::core::option::Option::None
                    }
                }
                ::core::option::Option::None => ::core::option::Option::None,
            }
        };
        let ::core::option::Option::Some($val) = __emit_chunk else {
            break $lbl;
        };
        $crate::__xform_internal!(@emit_async $self, $val, $lbl, $flow, $sink, [$($od)* o], [$($sd)* s], $($rest)*);
    };
    (
        @emit_async $self:ident, $val:ident, $lbl:lifetime, $flow:ident, $sink:tt,
        [$($od:tt)*], [$($sd:tt)*], [($($l:literal)?) $s:literal map_async($f:expr)] $($rest:tt)*
    ) => {
        $crate::__xform_internal!(@trace_stage ($($l)?) $s);
        let $val = {
            let __fut = ($crate::__xform_internal!(@slot $self.0.ops, [$($od)*]))($val);
            __fut
        }.await;
        $crate::__xform_internal!(@emit_async $self, $val, $lbl, $flow, $sink, [$($od)* o], [$($sd)*], $($rest)*);
    };
    (
        @emit_async $self:ident, $val:ident, $lbl:lifetime, $flow:ident, $sink:tt,
        [$($od:tt)*], [$($sd:tt)*], [($($l:literal)?) $s:literal and_then_async($f:expr)] $($rest:tt)*
    ) => {
        $crate::__xform_internal!(@trace_stage ($($l)?) $s);
        let $val = match {
            let __fut = ($crate::__xform_internal!(@slot $self.0.ops, [$($od)*]))($val);
            __fut
        }.await {
            ::core::result::Result::Ok(__ok) => __ok,
            ::core::result::Result::Err(__err) => {
                $crate::__xform_internal!(@trace_error ($($l)?) $s);
                return ::core::result::Result::Err(__err);
            }
        };
        $crate::__xform_internal!(@emit_async $self, $val, $lbl, $flow, $sink, [$($od)* o], [$($sd)*], $($rest)*);
    };
    (
        @emit_async $self:ident, $val:ident, $lbl:lifetime, $flow:ident, $sink:tt,
        [$($od:tt)*], [$($sd:tt)*], [($($l:literal)?) $s:literal filter_map_async($f:expr)] $($rest:tt)*
    ) => {
        $crate::__xform_internal!(@trace_stage ($($l)?) $s);
        let __opt = {
            let __fut = ($crate::__xform_internal!(@slot $self.0.ops, [$($od)*]))($val);
            __fut
        }.await;
        let ::core::option::Option::Some($val) = __opt else {
            break $lbl;
        };
        $crate::__xform_internal!(@emit_async $self, $val, $lbl, $flow, $sink, [$($od)* o], [$($sd)*], $($rest)*);
    };
    (
        @emit_async $self:ident, $val:ident, $lbl:lifetime, $flow:ident, $sink:tt,
        [$($od:tt)*], [$($sd:tt)*], [($($l:literal)?) $s:literal try_filter_map_async($f:expr)] $($rest:tt)*
    ) => {
        $crate::__xform_internal!(@trace_stage ($($l)?) $s);
        let __opt = match {
            let __fut = ($crate::__xform_internal!(@slot $self.0.ops, [$($od)*]))($val);
            __fut
        }.await {
            ::core::result::Result::Ok(__ok) => __ok,
            ::core::result::Result::Err(__err) => {
                $crate::__xform_internal!(@trace_error ($($l)?) $s);
                return ::core::result::Result::Err(__err);
            }
        };
        let ::core::option::Option::Some($val) = __opt else {
            break $lbl;
        };
        $crate::__xform_internal!(@emit_async $self, $val, $lbl, $flow, $sink, [$($od)* o], [$($sd)*], $($rest)*);
    };

    // `@flush_async` (cascades upstream-to-downstream sequentially across `.await` points)
    (@flush_async $self:ident, $sink:tt, [$($od:tt)*], [$($sd:tt)*],) => {};
    (
        @flush_async $self:ident, $sink:tt, [$($od:tt)*], [$($sd:tt)*],
        [($($l:literal)?) $s:literal chunk($n:expr)] $($rest:tt)*
    ) => {
        let __taken_buf = ($crate::__xform_internal!(@slot $self.0.state, [$($sd)*])).take();
        if let ::core::option::Option::Some(__buf) = __taken_buf {
            if !__buf.is_empty() {
                let mut __stage_flow = $crate::StepFlow::Continue;
                '__flush_item: {
                    let __fval = __buf;
                    $crate::__xform_internal!(
                        @emit_async $self, __fval, '__flush_item, __stage_flow, $sink,
                        [$($od)* o], [$($sd)* s], $($rest)*
                    );
                }
                if ::core::matches!(__stage_flow, $crate::StepFlow::SinkClosed) {
                    return ::core::result::Result::Ok($crate::StepFlow::SinkClosed);
                }
            }
        }
        $crate::__xform_internal!(@flush_async $self, $sink, [$($od)* o], [$($sd)* s], $($rest)*);
    };
    (
        @flush_async $self:ident, $sink:tt, [$($od:tt)*], [$($sd:tt)*],
        [($($l:literal)?) $s:literal reduce($init:expr, $f:expr)] $($rest:tt)*
    ) => {
        let __taken_acc = ($crate::__xform_internal!(@slot $self.0.state, [$($sd)*])).take();
        if let ::core::option::Option::Some(__acc) = __taken_acc {
            let mut __stage_flow = $crate::StepFlow::Continue;
            '__flush_item: {
                let __fval = __acc;
                $crate::__xform_internal!(
                    @emit_async $self, __fval, '__flush_item, __stage_flow, $sink,
                    [$($od)* o], [$($sd)* s], $($rest)*
                );
            }
            if ::core::matches!(__stage_flow, $crate::StepFlow::SinkClosed) {
                return ::core::result::Result::Ok($crate::StepFlow::SinkClosed);
            }
        }
        $crate::__xform_internal!(@flush_async $self, $sink, [$($od)* o], [$($sd)* s], $($rest)*);
    };
    (
        @flush_async $self:ident, $sink:tt, [$($od:tt)*], [$($sd:tt)*],
        [($($l:literal)?) $s:literal batch($n:expr)] $($rest:tt)*
    ) => {
        ($crate::__xform_internal!(@slot $self.0.state, [$($sd)*])).clear();
        $crate::__xform_internal!(@flush_async $self, $sink, [$($od)* o], [$($sd)* s], $($rest)*);
    };
    (
        @flush_async $self:ident, $sink:tt, [$($od:tt)*], [$($sd:tt)*],
        [($($l:literal)?) $s:literal chunk_timeout($n:expr, $dur:expr)] $($rest:tt)*
    ) => {
        let __taken_buf = {
            let (__opt_buf, _dur, __deadline) =
                &mut ($crate::__xform_internal!(@slot $self.0.state, [$($sd)*]));
            *__deadline = ::core::option::Option::None;
            __opt_buf.take()
        };
        if let ::core::option::Option::Some(__buf) = __taken_buf {
            if !__buf.is_empty() {
                let mut __stage_flow = $crate::StepFlow::Continue;
                '__flush_item: {
                    let __fval = __buf;
                    $crate::__xform_internal!(
                        @emit_async $self, __fval, '__flush_item, __stage_flow, $sink,
                        [$($od)* o], [$($sd)* s], $($rest)*
                    );
                }
                if ::core::matches!(__stage_flow, $crate::StepFlow::SinkClosed) {
                    return ::core::result::Result::Ok($crate::StepFlow::SinkClosed);
                }
            }
        }
        $crate::__xform_internal!(@flush_async $self, $sink, [$($od)* o], [$($sd)* s], $($rest)*);
    };
    (
        @flush_async $self:ident, $sink:tt, [$($od:tt)*], [$($sd:tt)*],
        [($($l:literal)?) $s:literal map($f:expr)] $($rest:tt)*
    ) => {
        $crate::__xform_internal!(@flush_async $self, $sink, [$($od)* o], [$($sd)*], $($rest)*);
    };
    (
        @flush_async $self:ident, $sink:tt, [$($od:tt)*], [$($sd:tt)*],
        [($($l:literal)?) $s:literal filter($f:expr)] $($rest:tt)*
    ) => {
        $crate::__xform_internal!(@flush_async $self, $sink, [$($od)* o], [$($sd)*], $($rest)*);
    };
    (
        @flush_async $self:ident, $sink:tt, [$($od:tt)*], [$($sd:tt)*],
        [($($l:literal)?) $s:literal filter_map($f:expr)] $($rest:tt)*
    ) => {
        $crate::__xform_internal!(@flush_async $self, $sink, [$($od)* o], [$($sd)*], $($rest)*);
    };
    (
        @flush_async $self:ident, $sink:tt, [$($od:tt)*], [$($sd:tt)*],
        [($($l:literal)?) $s:literal inspect($f:expr)] $($rest:tt)*
    ) => {
        $crate::__xform_internal!(@flush_async $self, $sink, [$($od)* o], [$($sd)*], $($rest)*);
    };
    (
        @flush_async $self:ident, $sink:tt, [$($od:tt)*], [$($sd:tt)*],
        [($($l:literal)?) $s:literal try_map($f:expr)] $($rest:tt)*
    ) => {
        $crate::__xform_internal!(@flush_async $self, $sink, [$($od)* o], [$($sd)*], $($rest)*);
    };
    (
        @flush_async $self:ident, $sink:tt, [$($od:tt)*], [$($sd:tt)*],
        [($($l:literal)?) $s:literal try_filter($f:expr)] $($rest:tt)*
    ) => {
        $crate::__xform_internal!(@flush_async $self, $sink, [$($od)* o], [$($sd)*], $($rest)*);
    };
    (
        @flush_async $self:ident, $sink:tt, [$($od:tt)*], [$($sd:tt)*],
        [($($l:literal)?) $s:literal flat_map($f:expr)] $($rest:tt)*
    ) => {
        $crate::__xform_internal!(@flush_async $self, $sink, [$($od)* o], [$($sd)* s], $($rest)*);
    };
    (
        @flush_async $self:ident, $sink:tt, [$($od:tt)*], [$($sd:tt)*],
        [($($l:literal)?) $s:literal flatten()] $($rest:tt)*
    ) => {
        $crate::__xform_internal!(@flush_async $self, $sink, [$($od)*], [$($sd)* s], $($rest)*);
    };
    (
        @flush_async $self:ident, $sink:tt, [$($od:tt)*], [$($sd:tt)*],
        [($($l:literal)?) $s:literal take($n:expr)] $($rest:tt)*
    ) => {
        $crate::__xform_internal!(@flush_async $self, $sink, [$($od)*], [$($sd)* s], $($rest)*);
    };
    (
        @flush_async $self:ident, $sink:tt, [$($od:tt)*], [$($sd:tt)*],
        [($($l:literal)?) $s:literal skip($n:expr)] $($rest:tt)*
    ) => {
        $crate::__xform_internal!(@flush_async $self, $sink, [$($od)*], [$($sd)* s], $($rest)*);
    };
    (
        @flush_async $self:ident, $sink:tt, [$($od:tt)*], [$($sd:tt)*],
        [($($l:literal)?) $s:literal take_while($f:expr)] $($rest:tt)*
    ) => {
        $crate::__xform_internal!(@flush_async $self, $sink, [$($od)* o], [$($sd)* s], $($rest)*);
    };
    (
        @flush_async $self:ident, $sink:tt, [$($od:tt)*], [$($sd:tt)*],
        [($($l:literal)?) $s:literal skip_while($f:expr)] $($rest:tt)*
    ) => {
        $crate::__xform_internal!(@flush_async $self, $sink, [$($od)* o], [$($sd)* s], $($rest)*);
    };
    (
        @flush_async $self:ident, $sink:tt, [$($od:tt)*], [$($sd:tt)*],
        [($($l:literal)?) $s:literal enumerate()] $($rest:tt)*
    ) => {
        $crate::__xform_internal!(@flush_async $self, $sink, [$($od)*], [$($sd)* s], $($rest)*);
    };
    (
        @flush_async $self:ident, $sink:tt, [$($od:tt)*], [$($sd:tt)*],
        [($($l:literal)?) $s:literal dedup()] $($rest:tt)*
    ) => {
        $crate::__xform_internal!(@flush_async $self, $sink, [$($od)*], [$($sd)* s], $($rest)*);
    };
    (
        @flush_async $self:ident, $sink:tt, [$($od:tt)*], [$($sd:tt)*],
        [($($l:literal)?) $s:literal scan($init:expr, $f:expr)] $($rest:tt)*
    ) => {
        $crate::__xform_internal!(@flush_async $self, $sink, [$($od)* o], [$($sd)* s], $($rest)*);
    };
    (
        @flush_async $self:ident, $sink:tt, [$($od:tt)*], [$($sd:tt)*],
        [($($l:literal)?) $s:literal map_async($f:expr)] $($rest:tt)*
    ) => {
        $crate::__xform_internal!(@flush_async $self, $sink, [$($od)* o], [$($sd)*], $($rest)*);
    };
    (
        @flush_async $self:ident, $sink:tt, [$($od:tt)*], [$($sd:tt)*],
        [($($l:literal)?) $s:literal and_then_async($f:expr)] $($rest:tt)*
    ) => {
        $crate::__xform_internal!(@flush_async $self, $sink, [$($od)* o], [$($sd)*], $($rest)*);
    };
    (
        @flush_async $self:ident, $sink:tt, [$($od:tt)*], [$($sd:tt)*],
        [($($l:literal)?) $s:literal filter_map_async($f:expr)] $($rest:tt)*
    ) => {
        $crate::__xform_internal!(@flush_async $self, $sink, [$($od)* o], [$($sd)*], $($rest)*);
    };
    (
        @flush_async $self:ident, $sink:tt, [$($od:tt)*], [$($sd:tt)*],
        [($($l:literal)?) $s:literal try_filter_map_async($f:expr)] $($rest:tt)*
    ) => {
        $crate::__xform_internal!(@flush_async $self, $sink, [$($od)* o], [$($sd)*], $($rest)*);
    };

    // `@next_deadline`: computes minimum active deadline across all `chunk_timeout` stages
    (@next_deadline $self:ident, $min:ident, [$($od:tt)*], [$($sd:tt)*],) => {};
    (
        @next_deadline $self:ident, $min:ident, [$($od:tt)*], [$($sd:tt)*],
        [($($l:literal)?) $s:literal chunk_timeout($n:expr, $dur:expr)] $($rest:tt)*
    ) => {
        if let ::core::option::Option::Some(__dl) =
            ($crate::__xform_internal!(@slot $self.0.state, [$($sd)*])).2
        {
            $min = match $min {
                ::core::option::Option::Some(__cur) if __cur <= __dl => {
                    ::core::option::Option::Some(__cur)
                }
                _ => ::core::option::Option::Some(__dl),
            };
        }
        $crate::__xform_internal!(@next_deadline $self, $min, [$($od)* o], [$($sd)* s], $($rest)*);
    };
    (
        @next_deadline $self:ident, $min:ident, [$($od:tt)*], [$($sd:tt)*],
        [($($l:literal)?) $s:literal map($f:expr)] $($rest:tt)*
    ) => {
        $crate::__xform_internal!(@next_deadline $self, $min, [$($od)* o], [$($sd)*], $($rest)*);
    };
    (
        @next_deadline $self:ident, $min:ident, [$($od:tt)*], [$($sd:tt)*],
        [($($l:literal)?) $s:literal filter($f:expr)] $($rest:tt)*
    ) => {
        $crate::__xform_internal!(@next_deadline $self, $min, [$($od)* o], [$($sd)*], $($rest)*);
    };
    (
        @next_deadline $self:ident, $min:ident, [$($od:tt)*], [$($sd:tt)*],
        [($($l:literal)?) $s:literal filter_map($f:expr)] $($rest:tt)*
    ) => {
        $crate::__xform_internal!(@next_deadline $self, $min, [$($od)* o], [$($sd)*], $($rest)*);
    };
    (
        @next_deadline $self:ident, $min:ident, [$($od:tt)*], [$($sd:tt)*],
        [($($l:literal)?) $s:literal inspect($f:expr)] $($rest:tt)*
    ) => {
        $crate::__xform_internal!(@next_deadline $self, $min, [$($od)* o], [$($sd)*], $($rest)*);
    };
    (
        @next_deadline $self:ident, $min:ident, [$($od:tt)*], [$($sd:tt)*],
        [($($l:literal)?) $s:literal try_map($f:expr)] $($rest:tt)*
    ) => {
        $crate::__xform_internal!(@next_deadline $self, $min, [$($od)* o], [$($sd)*], $($rest)*);
    };
    (
        @next_deadline $self:ident, $min:ident, [$($od:tt)*], [$($sd:tt)*],
        [($($l:literal)?) $s:literal try_filter($f:expr)] $($rest:tt)*
    ) => {
        $crate::__xform_internal!(@next_deadline $self, $min, [$($od)* o], [$($sd)*], $($rest)*);
    };
    (
        @next_deadline $self:ident, $min:ident, [$($od:tt)*], [$($sd:tt)*],
        [($($l:literal)?) $s:literal flat_map($f:expr)] $($rest:tt)*
    ) => {
        $crate::__xform_internal!(@next_deadline $self, $min, [$($od)* o], [$($sd)* s], $($rest)*);
    };
    (
        @next_deadline $self:ident, $min:ident, [$($od:tt)*], [$($sd:tt)*],
        [($($l:literal)?) $s:literal flatten()] $($rest:tt)*
    ) => {
        $crate::__xform_internal!(@next_deadline $self, $min, [$($od)*], [$($sd)* s], $($rest)*);
    };
    (
        @next_deadline $self:ident, $min:ident, [$($od:tt)*], [$($sd:tt)*],
        [($($l:literal)?) $s:literal take($n:expr)] $($rest:tt)*
    ) => {
        $crate::__xform_internal!(@next_deadline $self, $min, [$($od)*], [$($sd)* s], $($rest)*);
    };
    (
        @next_deadline $self:ident, $min:ident, [$($od:tt)*], [$($sd:tt)*],
        [($($l:literal)?) $s:literal skip($n:expr)] $($rest:tt)*
    ) => {
        $crate::__xform_internal!(@next_deadline $self, $min, [$($od)*], [$($sd)* s], $($rest)*);
    };
    (
        @next_deadline $self:ident, $min:ident, [$($od:tt)*], [$($sd:tt)*],
        [($($l:literal)?) $s:literal take_while($f:expr)] $($rest:tt)*
    ) => {
        $crate::__xform_internal!(@next_deadline $self, $min, [$($od)* o], [$($sd)* s], $($rest)*);
    };
    (
        @next_deadline $self:ident, $min:ident, [$($od:tt)*], [$($sd:tt)*],
        [($($l:literal)?) $s:literal skip_while($f:expr)] $($rest:tt)*
    ) => {
        $crate::__xform_internal!(@next_deadline $self, $min, [$($od)* o], [$($sd)* s], $($rest)*);
    };
    (
        @next_deadline $self:ident, $min:ident, [$($od:tt)*], [$($sd:tt)*],
        [($($l:literal)?) $s:literal enumerate()] $($rest:tt)*
    ) => {
        $crate::__xform_internal!(@next_deadline $self, $min, [$($od)*], [$($sd)* s], $($rest)*);
    };
    (
        @next_deadline $self:ident, $min:ident, [$($od:tt)*], [$($sd:tt)*],
        [($($l:literal)?) $s:literal dedup()] $($rest:tt)*
    ) => {
        $crate::__xform_internal!(@next_deadline $self, $min, [$($od)*], [$($sd)* s], $($rest)*);
    };
    (
        @next_deadline $self:ident, $min:ident, [$($od:tt)*], [$($sd:tt)*],
        [($($l:literal)?) $s:literal scan($init:expr, $f:expr)] $($rest:tt)*
    ) => {
        $crate::__xform_internal!(@next_deadline $self, $min, [$($od)* o], [$($sd)* s], $($rest)*);
    };
    (
        @next_deadline $self:ident, $min:ident, [$($od:tt)*], [$($sd:tt)*],
        [($($l:literal)?) $s:literal reduce($init:expr, $f:expr)] $($rest:tt)*
    ) => {
        $crate::__xform_internal!(@next_deadline $self, $min, [$($od)* o], [$($sd)* s], $($rest)*);
    };
    (
        @next_deadline $self:ident, $min:ident, [$($od:tt)*], [$($sd:tt)*],
        [($($l:literal)?) $s:literal chunk($n:expr)] $($rest:tt)*
    ) => {
        $crate::__xform_internal!(@next_deadline $self, $min, [$($od)* o], [$($sd)* s], $($rest)*);
    };
    (
        @next_deadline $self:ident, $min:ident, [$($od:tt)*], [$($sd:tt)*],
        [($($l:literal)?) $s:literal batch($n:expr)] $($rest:tt)*
    ) => {
        $crate::__xform_internal!(@next_deadline $self, $min, [$($od)* o], [$($sd)* s], $($rest)*);
    };
    (
        @next_deadline $self:ident, $min:ident, [$($od:tt)*], [$($sd:tt)*],
        [($($l:literal)?) $s:literal map_async($f:expr)] $($rest:tt)*
    ) => {
        $crate::__xform_internal!(@next_deadline $self, $min, [$($od)* o], [$($sd)*], $($rest)*);
    };
    (
        @next_deadline $self:ident, $min:ident, [$($od:tt)*], [$($sd:tt)*],
        [($($l:literal)?) $s:literal and_then_async($f:expr)] $($rest:tt)*
    ) => {
        $crate::__xform_internal!(@next_deadline $self, $min, [$($od)* o], [$($sd)*], $($rest)*);
    };
    (
        @next_deadline $self:ident, $min:ident, [$($od:tt)*], [$($sd:tt)*],
        [($($l:literal)?) $s:literal filter_map_async($f:expr)] $($rest:tt)*
    ) => {
        $crate::__xform_internal!(@next_deadline $self, $min, [$($od)* o], [$($sd)*], $($rest)*);
    };
    (
        @next_deadline $self:ident, $min:ident, [$($od:tt)*], [$($sd:tt)*],
        [($($l:literal)?) $s:literal try_filter_map_async($f:expr)] $($rest:tt)*
    ) => {
        $crate::__xform_internal!(@next_deadline $self, $min, [$($od)* o], [$($sd)*], $($rest)*);
    };

    // `@poll_timeout_async`: flushes expired `chunk_timeout` stages upstream-to-downstream
    (@poll_timeout_async $self:ident, $now:ident, $sink:tt, [$($od:tt)*], [$($sd:tt)*],) => {};
    (
        @poll_timeout_async $self:ident, $now:ident, $sink:tt, [$($od:tt)*], [$($sd:tt)*],
        [($($l:literal)?) $s:literal chunk_timeout($n:expr, $dur:expr)] $($rest:tt)*
    ) => {
        let __expired_buf = {
            let (__opt_buf, _dur, __deadline) =
                &mut ($crate::__xform_internal!(@slot $self.0.state, [$($sd)*]));
            if let ::core::option::Option::Some(__dl) = *__deadline {
                if __dl <= $now {
                    *__deadline = ::core::option::Option::None;
                    match __opt_buf.as_mut() {
                        ::core::option::Option::Some(__buf) if !__buf.is_empty() => {
                            ::core::option::Option::Some(::core::mem::take(__buf))
                        }
                        _ => ::core::option::Option::None,
                    }
                } else {
                    ::core::option::Option::None
                }
            } else {
                ::core::option::Option::None
            }
        };
        if let ::core::option::Option::Some(__buf) = __expired_buf {
            let mut __stage_flow = $crate::StepFlow::Continue;
            '__timeout_item: {
                let __tval = __buf;
                $crate::__xform_internal!(
                    @emit_async $self, __tval, '__timeout_item, __stage_flow, $sink,
                    [$($od)* o], [$($sd)* s], $($rest)*
                );
            }
            match __stage_flow {
                $crate::StepFlow::Continue => {}
                $crate::StepFlow::SourceDone => {
                    return ::core::result::Result::Ok($crate::StepFlow::SourceDone);
                }
                $crate::StepFlow::SinkClosed => {
                    return ::core::result::Result::Ok($crate::StepFlow::SinkClosed);
                }
            }
        }
        $crate::__xform_internal!(
            @poll_timeout_async $self, $now, $sink, [$($od)* o], [$($sd)* s], $($rest)*
        );
    };
    (
        @poll_timeout_async $self:ident, $now:ident, $sink:tt, [$($od:tt)*], [$($sd:tt)*],
        [($($l:literal)?) $s:literal map($f:expr)] $($rest:tt)*
    ) => {
        $crate::__xform_internal!(@poll_timeout_async $self, $now, $sink, [$($od)* o], [$($sd)*], $($rest)*);
    };
    (
        @poll_timeout_async $self:ident, $now:ident, $sink:tt, [$($od:tt)*], [$($sd:tt)*],
        [($($l:literal)?) $s:literal filter($f:expr)] $($rest:tt)*
    ) => {
        $crate::__xform_internal!(@poll_timeout_async $self, $now, $sink, [$($od)* o], [$($sd)*], $($rest)*);
    };
    (
        @poll_timeout_async $self:ident, $now:ident, $sink:tt, [$($od:tt)*], [$($sd:tt)*],
        [($($l:literal)?) $s:literal filter_map($f:expr)] $($rest:tt)*
    ) => {
        $crate::__xform_internal!(@poll_timeout_async $self, $now, $sink, [$($od)* o], [$($sd)*], $($rest)*);
    };
    (
        @poll_timeout_async $self:ident, $now:ident, $sink:tt, [$($od:tt)*], [$($sd:tt)*],
        [($($l:literal)?) $s:literal inspect($f:expr)] $($rest:tt)*
    ) => {
        $crate::__xform_internal!(@poll_timeout_async $self, $now, $sink, [$($od)* o], [$($sd)*], $($rest)*);
    };
    (
        @poll_timeout_async $self:ident, $now:ident, $sink:tt, [$($od:tt)*], [$($sd:tt)*],
        [($($l:literal)?) $s:literal try_map($f:expr)] $($rest:tt)*
    ) => {
        $crate::__xform_internal!(@poll_timeout_async $self, $now, $sink, [$($od)* o], [$($sd)*], $($rest)*);
    };
    (
        @poll_timeout_async $self:ident, $now:ident, $sink:tt, [$($od:tt)*], [$($sd:tt)*],
        [($($l:literal)?) $s:literal try_filter($f:expr)] $($rest:tt)*
    ) => {
        $crate::__xform_internal!(@poll_timeout_async $self, $now, $sink, [$($od)* o], [$($sd)*], $($rest)*);
    };
    (
        @poll_timeout_async $self:ident, $now:ident, $sink:tt, [$($od:tt)*], [$($sd:tt)*],
        [($($l:literal)?) $s:literal flat_map($f:expr)] $($rest:tt)*
    ) => {
        $crate::__xform_internal!(@poll_timeout_async $self, $now, $sink, [$($od)* o], [$($sd)* s], $($rest)*);
    };
    (
        @poll_timeout_async $self:ident, $now:ident, $sink:tt, [$($od:tt)*], [$($sd:tt)*],
        [($($l:literal)?) $s:literal flatten()] $($rest:tt)*
    ) => {
        $crate::__xform_internal!(@poll_timeout_async $self, $now, $sink, [$($od)*], [$($sd)* s], $($rest)*);
    };
    (
        @poll_timeout_async $self:ident, $now:ident, $sink:tt, [$($od:tt)*], [$($sd:tt)*],
        [($($l:literal)?) $s:literal take($n:expr)] $($rest:tt)*
    ) => {
        $crate::__xform_internal!(@poll_timeout_async $self, $now, $sink, [$($od)*], [$($sd)* s], $($rest)*);
    };
    (
        @poll_timeout_async $self:ident, $now:ident, $sink:tt, [$($od:tt)*], [$($sd:tt)*],
        [($($l:literal)?) $s:literal skip($n:expr)] $($rest:tt)*
    ) => {
        $crate::__xform_internal!(@poll_timeout_async $self, $now, $sink, [$($od)*], [$($sd)* s], $($rest)*);
    };
    (
        @poll_timeout_async $self:ident, $now:ident, $sink:tt, [$($od:tt)*], [$($sd:tt)*],
        [($($l:literal)?) $s:literal take_while($f:expr)] $($rest:tt)*
    ) => {
        $crate::__xform_internal!(@poll_timeout_async $self, $now, $sink, [$($od)* o], [$($sd)* s], $($rest)*);
    };
    (
        @poll_timeout_async $self:ident, $now:ident, $sink:tt, [$($od:tt)*], [$($sd:tt)*],
        [($($l:literal)?) $s:literal skip_while($f:expr)] $($rest:tt)*
    ) => {
        $crate::__xform_internal!(@poll_timeout_async $self, $now, $sink, [$($od)* o], [$($sd)* s], $($rest)*);
    };
    (
        @poll_timeout_async $self:ident, $now:ident, $sink:tt, [$($od:tt)*], [$($sd:tt)*],
        [($($l:literal)?) $s:literal enumerate()] $($rest:tt)*
    ) => {
        $crate::__xform_internal!(@poll_timeout_async $self, $now, $sink, [$($od)*], [$($sd)* s], $($rest)*);
    };
    (
        @poll_timeout_async $self:ident, $now:ident, $sink:tt, [$($od:tt)*], [$($sd:tt)*],
        [($($l:literal)?) $s:literal dedup()] $($rest:tt)*
    ) => {
        $crate::__xform_internal!(@poll_timeout_async $self, $now, $sink, [$($od)*], [$($sd)* s], $($rest)*);
    };
    (
        @poll_timeout_async $self:ident, $now:ident, $sink:tt, [$($od:tt)*], [$($sd:tt)*],
        [($($l:literal)?) $s:literal scan($init:expr, $f:expr)] $($rest:tt)*
    ) => {
        $crate::__xform_internal!(@poll_timeout_async $self, $now, $sink, [$($od)* o], [$($sd)* s], $($rest)*);
    };
    (
        @poll_timeout_async $self:ident, $now:ident, $sink:tt, [$($od:tt)*], [$($sd:tt)*],
        [($($l:literal)?) $s:literal reduce($init:expr, $f:expr)] $($rest:tt)*
    ) => {
        $crate::__xform_internal!(@poll_timeout_async $self, $now, $sink, [$($od)* o], [$($sd)* s], $($rest)*);
    };
    (
        @poll_timeout_async $self:ident, $now:ident, $sink:tt, [$($od:tt)*], [$($sd:tt)*],
        [($($l:literal)?) $s:literal chunk($n:expr)] $($rest:tt)*
    ) => {
        $crate::__xform_internal!(@poll_timeout_async $self, $now, $sink, [$($od)* o], [$($sd)* s], $($rest)*);
    };
    (
        @poll_timeout_async $self:ident, $now:ident, $sink:tt, [$($od:tt)*], [$($sd:tt)*],
        [($($l:literal)?) $s:literal batch($n:expr)] $($rest:tt)*
    ) => {
        $crate::__xform_internal!(@poll_timeout_async $self, $now, $sink, [$($od)* o], [$($sd)* s], $($rest)*);
    };
    (
        @poll_timeout_async $self:ident, $now:ident, $sink:tt, [$($od:tt)*], [$($sd:tt)*],
        [($($l:literal)?) $s:literal map_async($f:expr)] $($rest:tt)*
    ) => {
        $crate::__xform_internal!(@poll_timeout_async $self, $now, $sink, [$($od)* o], [$($sd)*], $($rest)*);
    };
    (
        @poll_timeout_async $self:ident, $now:ident, $sink:tt, [$($od:tt)*], [$($sd:tt)*],
        [($($l:literal)?) $s:literal and_then_async($f:expr)] $($rest:tt)*
    ) => {
        $crate::__xform_internal!(@poll_timeout_async $self, $now, $sink, [$($od)* o], [$($sd)*], $($rest)*);
    };
    (
        @poll_timeout_async $self:ident, $now:ident, $sink:tt, [$($od:tt)*], [$($sd:tt)*],
        [($($l:literal)?) $s:literal filter_map_async($f:expr)] $($rest:tt)*
    ) => {
        $crate::__xform_internal!(@poll_timeout_async $self, $now, $sink, [$($od)* o], [$($sd)*], $($rest)*);
    };
    (
        @poll_timeout_async $self:ident, $now:ident, $sink:tt, [$($od:tt)*], [$($sd:tt)*],
        [($($l:literal)?) $s:literal try_filter_map_async($f:expr)] $($rest:tt)*
    ) => {
        $crate::__xform_internal!(@poll_timeout_async $self, $now, $sink, [$($od)* o], [$($sd)*], $($rest)*);
    };

    // =========================================================================
    // PASS 5C: `Describe` IMPL & TRACING HOOK HELPERS
    // =========================================================================
    (@opt_label ()) => { ::core::option::Option::None };
    (@opt_label ($l:literal)) => { ::core::option::Option::Some($l) };

    (@opt_cow_label ()) => { ::core::option::Option::None };
    (@opt_cow_label ($l:literal)) => {
        ::core::option::Option::Some($crate::__private::Cow::Borrowed($l))
    };

    (@trace_stage () $op:literal) => {};
    (@trace_stage ($l:literal) $op:literal) => {
        $crate::__private::trace_stage_enter($l, $op);
    };

    (@trace_error () $op:literal) => {
        $crate::__private::trace_stage_error(::core::option::Option::None, $op);
    };
    (@trace_error ($l:literal) $op:literal) => {
        $crate::__private::trace_stage_error(::core::option::Option::Some($l), $op);
    };

    (
        @emit_describe_impl ($is_async:expr) ($out_ty:ty) [$($params:ident)*] [$($bounds:tt)*]
        [$($ops_acc:ty),*] [$($st_acc:ty),*] [$($stages:tt)*]
    ) => {
        #[allow(clippy::all, clippy::pedantic, unused_mut)]
        impl<__In, __Err $(, $params)*> $crate::Describe
            for __Xform<
                __In,
                __Err,
                $crate::__xform_internal!(@nested_ty $($ops_acc),*),
                $crate::__xform_internal!(@nested_ty $($st_acc),*),
            >
        where
            $($bounds)*
        {
            fn describe(&self) -> $crate::PipelineDescriptor {
                let mut __stages = $crate::__private::Vec::new();
                $crate::__xform_internal!(
                    @describe_stages self, __stages, [], [], $($stages)*
                );
                $crate::PipelineDescriptor {
                    name: ::core::option::Option::None,
                    input_type: $crate::__private::Cow::Borrowed(::core::any::type_name::<__In>()),
                    output_type: $crate::__private::Cow::Borrowed(::core::any::type_name::<$out_ty>()),
                    error_type: $crate::__private::Cow::Borrowed(::core::any::type_name::<__Err>()),
                    is_async: $is_async,
                    stages: __stages,
                }
            }
        }
    };

    (@describe_stages $self:ident, $out:ident, [$($od:tt)*], [$($sd:tt)*],) => {};
    (
        @describe_stages $self:ident, $out:ident, [$($od:tt)*], [$($sd:tt)*],
        [($($l:literal)?) $s:literal map($f:expr)] $($rest:tt)*
    ) => {
        $out.push($crate::StageDescriptor {
            operator: $crate::__private::Cow::Borrowed($s),
            label: $crate::__xform_internal!(@opt_cow_label ($($l)?)),
            kind: $crate::StageKind::Stateless,
            detail: ::core::option::Option::None,
            children: $crate::__private::Vec::new(),
        });
        $crate::__xform_internal!(@describe_stages $self, $out, [$($od)* o], [$($sd)*], $($rest)*);
    };
    (
        @describe_stages $self:ident, $out:ident, [$($od:tt)*], [$($sd:tt)*],
        [($($l:literal)?) $s:literal filter($f:expr)] $($rest:tt)*
    ) => {
        $out.push($crate::StageDescriptor {
            operator: $crate::__private::Cow::Borrowed($s),
            label: $crate::__xform_internal!(@opt_cow_label ($($l)?)),
            kind: $crate::StageKind::Stateless,
            detail: ::core::option::Option::None,
            children: $crate::__private::Vec::new(),
        });
        $crate::__xform_internal!(@describe_stages $self, $out, [$($od)* o], [$($sd)*], $($rest)*);
    };
    (
        @describe_stages $self:ident, $out:ident, [$($od:tt)*], [$($sd:tt)*],
        [($($l:literal)?) $s:literal filter_map($f:expr)] $($rest:tt)*
    ) => {
        $out.push($crate::StageDescriptor {
            operator: $crate::__private::Cow::Borrowed($s),
            label: $crate::__xform_internal!(@opt_cow_label ($($l)?)),
            kind: $crate::StageKind::Stateless,
            detail: ::core::option::Option::None,
            children: $crate::__private::Vec::new(),
        });
        $crate::__xform_internal!(@describe_stages $self, $out, [$($od)* o], [$($sd)*], $($rest)*);
    };
    (
        @describe_stages $self:ident, $out:ident, [$($od:tt)*], [$($sd:tt)*],
        [($($l:literal)?) $s:literal inspect($f:expr)] $($rest:tt)*
    ) => {
        $out.push($crate::StageDescriptor {
            operator: $crate::__private::Cow::Borrowed($s),
            label: $crate::__xform_internal!(@opt_cow_label ($($l)?)),
            kind: $crate::StageKind::Stateless,
            detail: ::core::option::Option::None,
            children: $crate::__private::Vec::new(),
        });
        $crate::__xform_internal!(@describe_stages $self, $out, [$($od)* o], [$($sd)*], $($rest)*);
    };
    (
        @describe_stages $self:ident, $out:ident, [$($od:tt)*], [$($sd:tt)*],
        [($($l:literal)?) $s:literal try_map($f:expr)] $($rest:tt)*
    ) => {
        $out.push($crate::StageDescriptor {
            operator: $crate::__private::Cow::Borrowed($s),
            label: $crate::__xform_internal!(@opt_cow_label ($($l)?)),
            kind: $crate::StageKind::Fallible,
            detail: ::core::option::Option::None,
            children: $crate::__private::Vec::new(),
        });
        $crate::__xform_internal!(@describe_stages $self, $out, [$($od)* o], [$($sd)*], $($rest)*);
    };
    (
        @describe_stages $self:ident, $out:ident, [$($od:tt)*], [$($sd:tt)*],
        [($($l:literal)?) $s:literal try_filter($f:expr)] $($rest:tt)*
    ) => {
        $out.push($crate::StageDescriptor {
            operator: $crate::__private::Cow::Borrowed($s),
            label: $crate::__xform_internal!(@opt_cow_label ($($l)?)),
            kind: $crate::StageKind::Fallible,
            detail: ::core::option::Option::None,
            children: $crate::__private::Vec::new(),
        });
        $crate::__xform_internal!(@describe_stages $self, $out, [$($od)* o], [$($sd)*], $($rest)*);
    };
    (
        @describe_stages $self:ident, $out:ident, [$($od:tt)*], [$($sd:tt)*],
        [($($l:literal)?) $s:literal flat_map($f:expr)] $($rest:tt)*
    ) => {
        $out.push($crate::StageDescriptor {
            operator: $crate::__private::Cow::Borrowed($s),
            label: $crate::__xform_internal!(@opt_cow_label ($($l)?)),
            kind: $crate::StageKind::FanOut,
            detail: ::core::option::Option::None,
            children: $crate::__private::Vec::new(),
        });
        $crate::__xform_internal!(@describe_stages $self, $out, [$($od)* o], [$($sd)* s], $($rest)*);
    };
    (
        @describe_stages $self:ident, $out:ident, [$($od:tt)*], [$($sd:tt)*],
        [($($l:literal)?) $s:literal flatten()] $($rest:tt)*
    ) => {
        $out.push($crate::StageDescriptor {
            operator: $crate::__private::Cow::Borrowed($s),
            label: $crate::__xform_internal!(@opt_cow_label ($($l)?)),
            kind: $crate::StageKind::FanOut,
            detail: ::core::option::Option::None,
            children: $crate::__private::Vec::new(),
        });
        $crate::__xform_internal!(@describe_stages $self, $out, [$($od)*], [$($sd)* s], $($rest)*);
    };
    (
        @describe_stages $self:ident, $out:ident, [$($od:tt)*], [$($sd:tt)*],
        [($($l:literal)?) $s:literal take($n:expr)] $($rest:tt)*
    ) => {
        $out.push($crate::StageDescriptor {
            operator: $crate::__private::Cow::Borrowed($s),
            label: $crate::__xform_internal!(@opt_cow_label ($($l)?)),
            kind: $crate::StageKind::Slicing,
            detail: ::core::option::Option::Some($crate::__private::format!(
                "n = {}",
                $crate::__xform_internal!(@slot $self.0.state, [$($sd)*])
            )),
            children: $crate::__private::Vec::new(),
        });
        $crate::__xform_internal!(@describe_stages $self, $out, [$($od)*], [$($sd)* s], $($rest)*);
    };
    (
        @describe_stages $self:ident, $out:ident, [$($od:tt)*], [$($sd:tt)*],
        [($($l:literal)?) $s:literal skip($n:expr)] $($rest:tt)*
    ) => {
        $out.push($crate::StageDescriptor {
            operator: $crate::__private::Cow::Borrowed($s),
            label: $crate::__xform_internal!(@opt_cow_label ($($l)?)),
            kind: $crate::StageKind::Slicing,
            detail: ::core::option::Option::Some($crate::__private::format!(
                "n = {}",
                $crate::__xform_internal!(@slot $self.0.state, [$($sd)*])
            )),
            children: $crate::__private::Vec::new(),
        });
        $crate::__xform_internal!(@describe_stages $self, $out, [$($od)*], [$($sd)* s], $($rest)*);
    };
    (
        @describe_stages $self:ident, $out:ident, [$($od:tt)*], [$($sd:tt)*],
        [($($l:literal)?) $s:literal take_while($f:expr)] $($rest:tt)*
    ) => {
        $out.push($crate::StageDescriptor {
            operator: $crate::__private::Cow::Borrowed($s),
            label: $crate::__xform_internal!(@opt_cow_label ($($l)?)),
            kind: $crate::StageKind::Slicing,
            detail: ::core::option::Option::None,
            children: $crate::__private::Vec::new(),
        });
        $crate::__xform_internal!(@describe_stages $self, $out, [$($od)* o], [$($sd)* s], $($rest)*);
    };
    (
        @describe_stages $self:ident, $out:ident, [$($od:tt)*], [$($sd:tt)*],
        [($($l:literal)?) $s:literal skip_while($f:expr)] $($rest:tt)*
    ) => {
        $out.push($crate::StageDescriptor {
            operator: $crate::__private::Cow::Borrowed($s),
            label: $crate::__xform_internal!(@opt_cow_label ($($l)?)),
            kind: $crate::StageKind::Slicing,
            detail: ::core::option::Option::None,
            children: $crate::__private::Vec::new(),
        });
        $crate::__xform_internal!(@describe_stages $self, $out, [$($od)* o], [$($sd)* s], $($rest)*);
    };
    (
        @describe_stages $self:ident, $out:ident, [$($od:tt)*], [$($sd:tt)*],
        [($($l:literal)?) $s:literal enumerate()] $($rest:tt)*
    ) => {
        $out.push($crate::StageDescriptor {
            operator: $crate::__private::Cow::Borrowed($s),
            label: $crate::__xform_internal!(@opt_cow_label ($($l)?)),
            kind: $crate::StageKind::Stateful,
            detail: ::core::option::Option::None,
            children: $crate::__private::Vec::new(),
        });
        $crate::__xform_internal!(@describe_stages $self, $out, [$($od)*], [$($sd)* s], $($rest)*);
    };
    (
        @describe_stages $self:ident, $out:ident, [$($od:tt)*], [$($sd:tt)*],
        [($($l:literal)?) $s:literal dedup()] $($rest:tt)*
    ) => {
        $out.push($crate::StageDescriptor {
            operator: $crate::__private::Cow::Borrowed($s),
            label: $crate::__xform_internal!(@opt_cow_label ($($l)?)),
            kind: $crate::StageKind::Stateful,
            detail: ::core::option::Option::None,
            children: $crate::__private::Vec::new(),
        });
        $crate::__xform_internal!(@describe_stages $self, $out, [$($od)*], [$($sd)* s], $($rest)*);
    };
    (
        @describe_stages $self:ident, $out:ident, [$($od:tt)*], [$($sd:tt)*],
        [($($l:literal)?) $s:literal scan($init:expr, $f:expr)] $($rest:tt)*
    ) => {
        $out.push($crate::StageDescriptor {
            operator: $crate::__private::Cow::Borrowed($s),
            label: $crate::__xform_internal!(@opt_cow_label ($($l)?)),
            kind: $crate::StageKind::Stateful,
            detail: ::core::option::Option::None,
            children: $crate::__private::Vec::new(),
        });
        $crate::__xform_internal!(@describe_stages $self, $out, [$($od)* o], [$($sd)* s], $($rest)*);
    };
    (
        @describe_stages $self:ident, $out:ident, [$($od:tt)*], [$($sd:tt)*],
        [($($l:literal)?) $s:literal reduce($init:expr, $f:expr)] $($rest:tt)*
    ) => {
        $out.push($crate::StageDescriptor {
            operator: $crate::__private::Cow::Borrowed($s),
            label: $crate::__xform_internal!(@opt_cow_label ($($l)?)),
            kind: $crate::StageKind::Reducing,
            detail: ::core::option::Option::None,
            children: $crate::__private::Vec::new(),
        });
        $crate::__xform_internal!(@describe_stages $self, $out, [$($od)* o], [$($sd)* s], $($rest)*);
    };
    (
        @describe_stages $self:ident, $out:ident, [$($od:tt)*], [$($sd:tt)*],
        [($($l:literal)?) $s:literal chunk($n:expr)] $($rest:tt)*
    ) => {
        $out.push($crate::StageDescriptor {
            operator: $crate::__private::Cow::Borrowed($s),
            label: $crate::__xform_internal!(@opt_cow_label ($($l)?)),
            kind: $crate::StageKind::Windowing,
            detail: ::core::option::Option::Some($crate::__private::format!(
                "n = {}",
                $crate::__xform_internal!(@slot $self.0.ops, [$($od)*])
            )),
            children: $crate::__private::Vec::new(),
        });
        $crate::__xform_internal!(@describe_stages $self, $out, [$($od)* o], [$($sd)* s], $($rest)*);
    };
    (
        @describe_stages $self:ident, $out:ident, [$($od:tt)*], [$($sd:tt)*],
        [($($l:literal)?) $s:literal batch($n:expr)] $($rest:tt)*
    ) => {
        $out.push($crate::StageDescriptor {
            operator: $crate::__private::Cow::Borrowed($s),
            label: $crate::__xform_internal!(@opt_cow_label ($($l)?)),
            kind: $crate::StageKind::Windowing,
            detail: ::core::option::Option::Some($crate::__private::format!(
                "n = {}",
                $crate::__xform_internal!(@slot $self.0.ops, [$($od)*])
            )),
            children: $crate::__private::Vec::new(),
        });
        $crate::__xform_internal!(@describe_stages $self, $out, [$($od)* o], [$($sd)* s], $($rest)*);
    };
    (
        @describe_stages $self:ident, $out:ident, [$($od:tt)*], [$($sd:tt)*],
        [($($l:literal)?) $s:literal chunk_timeout($n:expr, $dur:expr)] $($rest:tt)*
    ) => {
        $out.push($crate::StageDescriptor {
            operator: $crate::__private::Cow::Borrowed($s),
            label: $crate::__xform_internal!(@opt_cow_label ($($l)?)),
            kind: $crate::StageKind::Windowing,
            detail: ::core::option::Option::Some($crate::__private::format!(
                "n = {}, timeout = {:?}",
                $crate::__xform_internal!(@slot $self.0.ops, [$($od)*]),
                ($crate::__xform_internal!(@slot $self.0.state, [$($sd)*])).1
            )),
            children: $crate::__private::Vec::new(),
        });
        $crate::__xform_internal!(@describe_stages $self, $out, [$($od)* o], [$($sd)* s], $($rest)*);
    };
    (
        @describe_stages $self:ident, $out:ident, [$($od:tt)*], [$($sd:tt)*],
        [($($l:literal)?) $s:literal map_async($f:expr)] $($rest:tt)*
    ) => {
        $out.push($crate::StageDescriptor {
            operator: $crate::__private::Cow::Borrowed($s),
            label: $crate::__xform_internal!(@opt_cow_label ($($l)?)),
            kind: $crate::StageKind::Async,
            detail: ::core::option::Option::None,
            children: $crate::__private::Vec::new(),
        });
        $crate::__xform_internal!(@describe_stages $self, $out, [$($od)* o], [$($sd)*], $($rest)*);
    };
    (
        @describe_stages $self:ident, $out:ident, [$($od:tt)*], [$($sd:tt)*],
        [($($l:literal)?) $s:literal and_then_async($f:expr)] $($rest:tt)*
    ) => {
        $out.push($crate::StageDescriptor {
            operator: $crate::__private::Cow::Borrowed($s),
            label: $crate::__xform_internal!(@opt_cow_label ($($l)?)),
            kind: $crate::StageKind::Async,
            detail: ::core::option::Option::None,
            children: $crate::__private::Vec::new(),
        });
        $crate::__xform_internal!(@describe_stages $self, $out, [$($od)* o], [$($sd)*], $($rest)*);
    };
    (
        @describe_stages $self:ident, $out:ident, [$($od:tt)*], [$($sd:tt)*],
        [($($l:literal)?) $s:literal filter_map_async($f:expr)] $($rest:tt)*
    ) => {
        $out.push($crate::StageDescriptor {
            operator: $crate::__private::Cow::Borrowed($s),
            label: $crate::__xform_internal!(@opt_cow_label ($($l)?)),
            kind: $crate::StageKind::Async,
            detail: ::core::option::Option::None,
            children: $crate::__private::Vec::new(),
        });
        $crate::__xform_internal!(@describe_stages $self, $out, [$($od)* o], [$($sd)*], $($rest)*);
    };
    (
        @describe_stages $self:ident, $out:ident, [$($od:tt)*], [$($sd:tt)*],
        [($($l:literal)?) $s:literal try_filter_map_async($f:expr)] $($rest:tt)*
    ) => {
        $out.push($crate::StageDescriptor {
            operator: $crate::__private::Cow::Borrowed($s),
            label: $crate::__xform_internal!(@opt_cow_label ($($l)?)),
            kind: $crate::StageKind::Async,
            detail: ::core::option::Option::None,
            children: $crate::__private::Vec::new(),
        });
        $crate::__xform_internal!(@describe_stages $self, $out, [$($od)* o], [$($sd)*], $($rest)*);
    };
}
