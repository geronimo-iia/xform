//! Pipeline DSL frontend: `$()=>*` parser, single-pass normalizer/mode detector, and pipe splitter.

/// Frontend compiler passes for [`xform!`](crate::xform) and [`define_transducer!`](crate::define_transducer).
#[doc(hidden)]
#[macro_export]
macro_rules! __xform_frontend {
    // =========================================================================
    // PASS 0: ZERO-RECURSION `$()=>*` STAGE PARSER
    // =========================================================================
    (
        @parse $target:tt $ctx:tt $init_mode:ident
        $( $([$lbl:literal])? $op:ident ( $($args:tt)* ) )=>* $(=>)?
    ) => {
        $crate::__xform_frontend! {
            @normalize $target $ctx $init_mode no_pipe []
            [ $( [($($lbl)?) $op ( $($args)* )] )* ]
        }
    };
    (@parse $target:tt $ctx:tt $init_mode:ident $($bad:tt)+) => {
        ::core::compile_error! { ::core::concat!(
            "xform!: unrecognized pipeline stage syntax near `",
            ::core::stringify!($($bad)+),
            "`"
        ) }
    };

    // =========================================================================
    // PASS 1: FUSED NORMALIZATION, ALIAS CANONICALIZATION & MODE/PIPE DETECTION
    // =========================================================================

    // Base cases: route to `define_transducer!` emitter, direct `@analyze` fast-path, or `@split_pipes`
    (@normalize xform_expr (($in_ty:ty), ($err_ty:ty)) $mode:ident no_pipe [$($stages:tt)*] []) => {
        $crate::__xform_analyze! {
            @entry $mode (type_in ($in_ty) ($err_ty)) [$($stages)*]
        }
    };
    (@normalize xform_expr (($in_ty:ty), ($err_ty:ty)) $mode:ident has_pipe [$($stages:tt)*] []) => {
        $crate::__xform_frontend! {
            @split_pipes $mode (root ($in_ty) ($err_ty)) [] [$($stages)*]
        }
    };
    (
        @normalize
        (define_fn [$($meta:tt)*] ($vis:vis) $name:ident ($($args:tt)*) ($in_ty:ty) ($out_ty:ty) ($err_ty:ty) { $($body:tt)* })
        () $mode:ident $_hp:ident $all:tt []
    ) => {
        $crate::__xform_define! {
            @fn_emit $mode [$($meta)*] ($vis) $name ($($args)*) ($in_ty) ($out_ty) ($err_ty) { $($body)* }
        }
    };
    (
        @normalize
        (define_struct [$($meta:tt)*] ($vis:vis) $name:ident ($($args:tt)*) ($in_ty:ty) ($out_ty:ty) ($err_ty:ty) { $($body:tt)* })
        () $mode:ident $_hp:ident $all:tt []
    ) => {
        $crate::__xform_define! {
            @struct_emit $mode [$($meta)*] ($vis) $name ($($args)*) ($in_ty) ($out_ty) ($err_ty) { $($body)* }
        }
    };

    // --- Synchronous segment operators ---
    (@normalize $t:tt $c:tt $m:ident $hp:ident [$($acc:tt)*] [[($($l:literal)?) map($f:expr $(,)?)] $($rest:tt)*]) => {
        $crate::__xform_frontend! { @normalize $t $c $m $hp [$($acc)* [($($l)?) "map" map($f)]] [$($rest)*] }
    };
    (@normalize $t:tt $c:tt $m:ident $hp:ident [$($acc:tt)*] [[($($l:literal)?) filter($f:expr $(,)?)] $($rest:tt)*]) => {
        $crate::__xform_frontend! { @normalize $t $c $m $hp [$($acc)* [($($l)?) "filter" filter($f)]] [$($rest)*] }
    };
    (@normalize $t:tt $c:tt $m:ident $hp:ident [$($acc:tt)*] [[($($l:literal)?) filter_map($f:expr $(,)?)] $($rest:tt)*]) => {
        $crate::__xform_frontend! { @normalize $t $c $m $hp [$($acc)* [($($l)?) "filter_map" filter_map($f)]] [$($rest)*] }
    };
    (@normalize $t:tt $c:tt $m:ident $hp:ident [$($acc:tt)*] [[($($l:literal)?) inspect($f:expr $(,)?)] $($rest:tt)*]) => {
        $crate::__xform_frontend! { @normalize $t $c $m $hp [$($acc)* [($($l)?) "inspect" inspect($f)]] [$($rest)*] }
    };
    (@normalize $t:tt $c:tt $m:ident $hp:ident [$($acc:tt)*] [[($($l:literal)?) tap($f:expr $(,)?)] $($rest:tt)*]) => {
        $crate::__xform_frontend! { @normalize $t $c $m $hp [$($acc)* [($($l)?) "tap" inspect($f)]] [$($rest)*] }
    };
    (@normalize $t:tt $c:tt $m:ident $hp:ident [$($acc:tt)*] [[($($l:literal)?) try_map($f:expr $(,)?)] $($rest:tt)*]) => {
        $crate::__xform_frontend! { @normalize $t $c $m $hp [$($acc)* [($($l)?) "try_map" try_map($f)]] [$($rest)*] }
    };
    (@normalize $t:tt $c:tt $m:ident $hp:ident [$($acc:tt)*] [[($($l:literal)?) and_then($f:expr $(,)?)] $($rest:tt)*]) => {
        $crate::__xform_frontend! { @normalize $t $c $m $hp [$($acc)* [($($l)?) "and_then" try_map($f)]] [$($rest)*] }
    };
    (@normalize $t:tt $c:tt $m:ident $hp:ident [$($acc:tt)*] [[($($l:literal)?) try_filter($f:expr $(,)?)] $($rest:tt)*]) => {
        $crate::__xform_frontend! { @normalize $t $c $m $hp [$($acc)* [($($l)?) "try_filter" try_filter($f)]] [$($rest)*] }
    };
    (@normalize $t:tt $c:tt $m:ident $hp:ident [$($acc:tt)*] [[($($l:literal)?) flat_map($f:expr $(,)?)] $($rest:tt)*]) => {
        $crate::__xform_frontend! { @normalize $t $c $m $hp [$($acc)* [($($l)?) "flat_map" flat_map($f)]] [$($rest)*] }
    };
    (@normalize $t:tt $c:tt $m:ident $hp:ident [$($acc:tt)*] [[($($l:literal)?) flatten()] $($rest:tt)*]) => {
        $crate::__xform_frontend! { @normalize $t $c $m $hp [$($acc)* [($($l)?) "flatten" flatten()]] [$($rest)*] }
    };
    (@normalize $t:tt $c:tt $m:ident $hp:ident [$($acc:tt)*] [[($($l:literal)?) take($n:expr $(,)?)] $($rest:tt)*]) => {
        $crate::__xform_frontend! { @normalize $t $c $m $hp [$($acc)* [($($l)?) "take" take($n)]] [$($rest)*] }
    };
    (@normalize $t:tt $c:tt $m:ident $hp:ident [$($acc:tt)*] [[($($l:literal)?) skip($n:expr $(,)?)] $($rest:tt)*]) => {
        $crate::__xform_frontend! { @normalize $t $c $m $hp [$($acc)* [($($l)?) "skip" skip($n)]] [$($rest)*] }
    };
    (@normalize $t:tt $c:tt $m:ident $hp:ident [$($acc:tt)*] [[($($l:literal)?) take_while($f:expr $(,)?)] $($rest:tt)*]) => {
        $crate::__xform_frontend! { @normalize $t $c $m $hp [$($acc)* [($($l)?) "take_while" take_while($f)]] [$($rest)*] }
    };
    (@normalize $t:tt $c:tt $m:ident $hp:ident [$($acc:tt)*] [[($($l:literal)?) skip_while($f:expr $(,)?)] $($rest:tt)*]) => {
        $crate::__xform_frontend! { @normalize $t $c $m $hp [$($acc)* [($($l)?) "skip_while" skip_while($f)]] [$($rest)*] }
    };
    (@normalize $t:tt $c:tt $m:ident $hp:ident [$($acc:tt)*] [[($($l:literal)?) enumerate()] $($rest:tt)*]) => {
        $crate::__xform_frontend! { @normalize $t $c $m $hp [$($acc)* [($($l)?) "enumerate" enumerate()]] [$($rest)*] }
    };
    (@normalize $t:tt $c:tt $m:ident $hp:ident [$($acc:tt)*] [[($($l:literal)?) dedup()] $($rest:tt)*]) => {
        $crate::__xform_frontend! { @normalize $t $c $m $hp [$($acc)* [($($l)?) "dedup" dedup()]] [$($rest)*] }
    };
    (@normalize $t:tt $c:tt $m:ident $hp:ident [$($acc:tt)*] [[($($l:literal)?) scan($init:expr, $f:expr $(,)?)] $($rest:tt)*]) => {
        $crate::__xform_frontend! { @normalize $t $c $m $hp [$($acc)* [($($l)?) "scan" scan($init, $f)]] [$($rest)*] }
    };
    (@normalize $t:tt $c:tt $m:ident $hp:ident [$($acc:tt)*] [[($($l:literal)?) reduce($init:expr, $f:expr $(,)?)] $($rest:tt)*]) => {
        $crate::__xform_frontend! { @normalize $t $c $m $hp [$($acc)* [($($l)?) "reduce" reduce($init, $f)]] [$($rest)*] }
    };
    (@normalize $t:tt $c:tt $m:ident $hp:ident [$($acc:tt)*] [[($($l:literal)?) fold($init:expr, $f:expr $(,)?)] $($rest:tt)*]) => {
        $crate::__xform_frontend! { @normalize $t $c $m $hp [$($acc)* [($($l)?) "fold" reduce($init, $f)]] [$($rest)*] }
    };
    (@normalize $t:tt $c:tt $m:ident $hp:ident [$($acc:tt)*] [[($($l:literal)?) chunk($n:expr $(,)?)] $($rest:tt)*]) => {
        $crate::__xform_frontend! { @normalize $t $c $m $hp [$($acc)* [($($l)?) "chunk" chunk($n)]] [$($rest)*] }
    };
    (@normalize $t:tt $c:tt $m:ident $hp:ident [$($acc:tt)*] [[($($l:literal)?) batch($n:expr $(,)?)] $($rest:tt)*]) => {
        $crate::__xform_frontend! { @normalize $t $c $m $hp [$($acc)* [($($l)?) "batch" batch($n)]] [$($rest)*] }
    };

    // --- Async-only segment operators (flip `$mode` -> `async_only`) ---
    (@normalize $t:tt $c:tt $_m:ident $hp:ident [$($acc:tt)*] [[($($l:literal)?) chunk_timeout($n:expr, $dur:expr $(,)?)] $($rest:tt)*]) => {
        $crate::__xform_frontend! { @normalize $t $c async_only $hp [$($acc)* [($($l)?) "chunk_timeout" chunk_timeout($n, $dur)]] [$($rest)*] }
    };
    (@normalize $t:tt $c:tt $_m:ident $hp:ident [$($acc:tt)*] [[($($l:literal)?) map_async($f:expr $(,)?)] $($rest:tt)*]) => {
        $crate::__xform_frontend! { @normalize $t $c async_only $hp [$($acc)* [($($l)?) "map_async" map_async($f)]] [$($rest)*] }
    };
    (@normalize $t:tt $c:tt $_m:ident $hp:ident [$($acc:tt)*] [[($($l:literal)?) and_then_async($f:expr $(,)?)] $($rest:tt)*]) => {
        $crate::__xform_frontend! { @normalize $t $c async_only $hp [$($acc)* [($($l)?) "and_then_async" and_then_async($f)]] [$($rest)*] }
    };
    (@normalize $t:tt $c:tt $_m:ident $hp:ident [$($acc:tt)*] [[($($l:literal)?) filter_map_async($f:expr $(,)?)] $($rest:tt)*]) => {
        $crate::__xform_frontend! { @normalize $t $c async_only $hp [$($acc)* [($($l)?) "filter_map_async" filter_map_async($f)]] [$($rest)*] }
    };
    (@normalize $t:tt $c:tt $_m:ident $hp:ident [$($acc:tt)*] [[($($l:literal)?) try_filter_map_async($f:expr $(,)?)] $($rest:tt)*]) => {
        $crate::__xform_frontend! { @normalize $t $c async_only $hp [$($acc)* [($($l)?) "try_filter_map_async" try_filter_map_async($f)]] [$($rest)*] }
    };

    // --- Composition operators (set `has_pipe`; `pipe_async` canonicalizes op to `pipe` + `async_only`) ---
    (@normalize $t:tt $c:tt $m:ident $_hp:ident [$($acc:tt)*] [[($($l:literal)?) pipe($sub:expr $(,)?)] $($rest:tt)*]) => {
        $crate::__xform_frontend! { @normalize $t $c $m has_pipe [$($acc)* [($($l)?) "pipe" pipe($sub)]] [$($rest)*] }
    };
    (@normalize $t:tt $c:tt $_m:ident $_hp:ident [$($acc:tt)*] [[($($l:literal)?) pipe_async($sub:expr $(,)?)] $($rest:tt)*]) => {
        $crate::__xform_frontend! { @normalize $t $c async_only has_pipe [$($acc)* [($($l)?) "pipe_async" pipe($sub)]] [$($rest)*] }
    };

    // --- Unknown operator or invalid arity diagnostic ---
    (@normalize $t:tt $c:tt $m:ident $hp:ident [$($acc:tt)*] [[($($l:literal)?) $unknown:ident ($($args:tt)*)] $($rest:tt)*]) => {
        ::core::compile_error! { ::core::concat!(
            "xform!: unknown operator or invalid arguments: `",
            ::core::stringify!($unknown($($args)*)),
            "`"
        ) }
    };

    // =========================================================================
    // PASS 1B: `@split_pipes` (Zero-overhead splicing of `pipe` / `pipe_async` segments)
    // =========================================================================

    // 1. `pipe` at the start of a pipeline
    (
        @split_pipes sync_and_async (root ($in_ty:ty) ($err_ty:ty)) []
        [[($($l:literal)?) $s:literal pipe($sub:expr)] $($rest:tt)*]
    ) => {
        $crate::__xform_frontend! {
            @split_pipes sync_and_async
            (prev ($in_ty) ($err_ty) (
                $crate::__private::bind_piped_sync::<$in_ty, $err_ty, _>(
                    $sub,
                    $s,
                    $crate::__xform_describe!(@opt_label ($($l)?)),
                )
            ))
            [] [$($rest)*]
        }
    };
    (
        @split_pipes async_only (root ($in_ty:ty) ($err_ty:ty)) []
        [[($($l:literal)?) $s:literal pipe($sub:expr)] $($rest:tt)*]
    ) => {
        $crate::__xform_frontend! {
            @split_pipes async_only
            (prev ($in_ty) ($err_ty) (
                $crate::__private::bind_piped_async::<$in_ty, $err_ty, _>(
                    $sub,
                    $s,
                    $crate::__xform_describe!(@opt_label ($($l)?)),
                )
            ))
            [] [$($rest)*]
        }
    };

    // 2. `pipe` after a fused head segment
    (
        @split_pipes sync_and_async (root ($in_ty:ty) ($err_ty:ty)) [$($seg:tt)+]
        [[($($l:literal)?) $s:literal pipe($sub:expr)] $($rest:tt)*]
    ) => {
        $crate::__xform_frontend! {
            @split_pipes sync_and_async
            (prev ($in_ty) ($err_ty) (
                $crate::__private::chain_sub_sync::<$in_ty, $err_ty, _, _>(
                    $crate::__xform_analyze!(@entry sync_and_async (type_in ($in_ty) ($err_ty)) [$($seg)+]),
                    $sub,
                    $s,
                    $crate::__xform_describe!(@opt_label ($($l)?)),
                )
            ))
            [] [$($rest)*]
        }
    };
    (
        @split_pipes async_only (root ($in_ty:ty) ($err_ty:ty)) [$($seg:tt)+]
        [[($($l:literal)?) $s:literal pipe($sub:expr)] $($rest:tt)*]
    ) => {
        $crate::__xform_frontend! {
            @split_pipes async_only
            (prev ($in_ty) ($err_ty) (
                $crate::__private::chain_sub_async::<$in_ty, $err_ty, _, _>(
                    $crate::__xform_analyze!(@entry async_only (type_in ($in_ty) ($err_ty)) [$($seg)+]),
                    $sub,
                    $s,
                    $crate::__xform_describe!(@opt_label ($($l)?)),
                )
            ))
            [] [$($rest)*]
        }
    };

    // 3. Back-to-back `pipe`
    (
        @split_pipes sync_and_async (prev ($in_ty:ty) ($err_ty:ty) ($prev_expr:expr)) []
        [[($($l:literal)?) $s:literal pipe($sub:expr)] $($rest:tt)*]
    ) => {
        $crate::__xform_frontend! {
            @split_pipes sync_and_async
            (prev ($in_ty) ($err_ty) (
                $crate::__private::chain_sub_sync::<$in_ty, $err_ty, _, _>(
                    $prev_expr,
                    $sub,
                    $s,
                    $crate::__xform_describe!(@opt_label ($($l)?)),
                )
            ))
            [] [$($rest)*]
        }
    };
    (
        @split_pipes async_only (prev ($in_ty:ty) ($err_ty:ty) ($prev_expr:expr)) []
        [[($($l:literal)?) $s:literal pipe($sub:expr)] $($rest:tt)*]
    ) => {
        $crate::__xform_frontend! {
            @split_pipes async_only
            (prev ($in_ty) ($err_ty) (
                $crate::__private::chain_sub_async::<$in_ty, $err_ty, _, _>(
                    $prev_expr,
                    $sub,
                    $s,
                    $crate::__xform_describe!(@opt_label ($($l)?)),
                )
            ))
            [] [$($rest)*]
        }
    };

    // 4. `pipe` after an intermediate fused segment
    (
        @split_pipes sync_and_async (prev ($in_ty:ty) ($err_ty:ty) ($prev_expr:expr)) [$($seg:tt)+]
        [[($($l:literal)?) $s:literal pipe($sub:expr)] $($rest:tt)*]
    ) => {
        $crate::__xform_frontend! {
            @split_pipes sync_and_async
            (prev ($in_ty) ($err_ty) (
                $crate::__private::chain_sub_sync::<$in_ty, $err_ty, _, _>(
                    $crate::__private::chain_next_sync::<$in_ty, _, _, $err_ty, _, _, _>(
                        $prev_expr,
                        |__marker| $crate::__xform_analyze!(
                            @entry sync_and_async (marker_in __marker) [$($seg)+]
                        ),
                    ),
                    $sub,
                    $s,
                    $crate::__xform_describe!(@opt_label ($($l)?)),
                )
            ))
            [] [$($rest)*]
        }
    };
    (
        @split_pipes async_only (prev ($in_ty:ty) ($err_ty:ty) ($prev_expr:expr)) [$($seg:tt)+]
        [[($($l:literal)?) $s:literal pipe($sub:expr)] $($rest:tt)*]
    ) => {
        $crate::__xform_frontend! {
            @split_pipes async_only
            (prev ($in_ty) ($err_ty) (
                $crate::__private::chain_sub_async::<$in_ty, $err_ty, _, _>(
                    $crate::__private::chain_next_async::<$in_ty, _, _, $err_ty, _, _, _>(
                        $prev_expr,
                        |__marker| $crate::__xform_analyze!(
                            @entry async_only (marker_in __marker) [$($seg)+]
                        ),
                    ),
                    $sub,
                    $s,
                    $crate::__xform_describe!(@opt_label ($($l)?)),
                )
            ))
            [] [$($rest)*]
        }
    };

    // 5. Accumulate any non-`pipe` stage into the current fused segment
    (@split_pipes $mode:ident $origin:tt [$($seg:tt)*] [$head:tt $($rest:tt)*]) => {
        $crate::__xform_frontend! {
            @split_pipes $mode $origin [$($seg)* $head] [$($rest)*]
        }
    };

    // 6. Terminal `@split_pipes` cases
    (@split_pipes $mode:ident (prev ($in_ty:ty) ($err_ty:ty) ($prev_expr:expr)) [] []) => {
        $prev_expr
    };
    (@split_pipes sync_and_async (prev ($in_ty:ty) ($err_ty:ty) ($prev_expr:expr)) [$($seg:tt)+] []) => {
        $crate::__private::chain_next_sync::<$in_ty, _, _, $err_ty, _, _, _>(
            $prev_expr,
            |__marker| $crate::__xform_analyze!(
                @entry sync_and_async (marker_in __marker) [$($seg)+]
            ),
        )
    };
    (@split_pipes async_only (prev ($in_ty:ty) ($err_ty:ty) ($prev_expr:expr)) [$($seg:tt)+] []) => {
        $crate::__private::chain_next_async::<$in_ty, _, _, $err_ty, _, _, _>(
            $prev_expr,
            |__marker| $crate::__xform_analyze!(
                @entry async_only (marker_in __marker) [$($seg)+]
            ),
        )
    };
}
