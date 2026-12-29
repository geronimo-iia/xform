//! Composite, decorator, loop, retry, and `switch` frontend rules for [`bt!`](crate::bt!).

/// Handles all non-leaf Behavior Tree nodes delegated from `__bt_frontend!(@walk ...)`.
#[doc(hidden)]
#[macro_export]
macro_rules! __bt_nodes {
    // =========================================================================
    // ZERO-SLOT UNARY DECORATORS (`invert`, `force_*`, `retry_until_*`)
    // =========================================================================
    (
        @walk $t:tt $c:tt $m:ident $pool:tt
        [$($params:ident)*] [$($sb:tt)*] [$($ab:tt)*]
        [$($ops:ty),* $(,)?] [$($st:ty),* $(,)?]
        [$($od:tt)*] [$($sd:tt)*] [$($build:tt)*] [$($stack:tt)*]
        [($($l:literal)?) invert($([$cl:literal])? $cop:ident $cargs:tt $(,)?)]
    ) => {
        $crate::__bt_nodes! { @push_unary $t $c $m $pool [$($params)*] [$($sb)*] [$($ab)*] [$($ops),*] [$($st),*] [$($od)*] [$($sd)*] [$($build)*] [$($stack)*] ($($l)?) "invert" invert none [($($cl)?) $cop $cargs] }
    };
    (
        @walk $t:tt $c:tt $m:ident $pool:tt
        [$($params:ident)*] [$($sb:tt)*] [$($ab:tt)*]
        [$($ops:ty),* $(,)?] [$($st:ty),* $(,)?]
        [$($od:tt)*] [$($sd:tt)*] [$($build:tt)*] [$($stack:tt)*]
        [($($l:literal)?) force_success($([$cl:literal])? $cop:ident $cargs:tt $(,)?)]
    ) => {
        $crate::__bt_nodes! { @push_unary $t $c $m $pool [$($params)*] [$($sb)*] [$($ab)*] [$($ops),*] [$($st),*] [$($od)*] [$($sd)*] [$($build)*] [$($stack)*] ($($l)?) "force_success" force_success none [($($cl)?) $cop $cargs] }
    };
    (
        @walk $t:tt $c:tt $m:ident $pool:tt
        [$($params:ident)*] [$($sb:tt)*] [$($ab:tt)*]
        [$($ops:ty),* $(,)?] [$($st:ty),* $(,)?]
        [$($od:tt)*] [$($sd:tt)*] [$($build:tt)*] [$($stack:tt)*]
        [($($l:literal)?) force_failure($([$cl:literal])? $cop:ident $cargs:tt $(,)?)]
    ) => {
        $crate::__bt_nodes! { @push_unary $t $c $m $pool [$($params)*] [$($sb)*] [$($ab)*] [$($ops),*] [$($st),*] [$($od)*] [$($sd)*] [$($build)*] [$($stack)*] ($($l)?) "force_failure" force_failure none [($($cl)?) $cop $cargs] }
    };
    (
        @walk $t:tt $c:tt $m:ident $pool:tt
        [$($params:ident)*] [$($sb:tt)*] [$($ab:tt)*]
        [$($ops:ty),* $(,)?] [$($st:ty),* $(,)?]
        [$($od:tt)*] [$($sd:tt)*] [$($build:tt)*] [$($stack:tt)*]
        [($($l:literal)?) retry_until_success($([$cl:literal])? $cop:ident $cargs:tt $(,)?)]
    ) => {
        $crate::__bt_nodes! { @push_unary $t $c $m $pool [$($params)*] [$($sb)*] [$($ab)*] [$($ops),*] [$($st),*] [$($od)*] [$($sd)*] [$($build)*] [$($stack)*] ($($l)?) "retry_until_success" retry_until_success none [($($cl)?) $cop $cargs] }
    };
    (
        @walk $t:tt $c:tt $m:ident $pool:tt
        [$($params:ident)*] [$($sb:tt)*] [$($ab:tt)*]
        [$($ops:ty),* $(,)?] [$($st:ty),* $(,)?]
        [$($od:tt)*] [$($sd:tt)*] [$($build:tt)*] [$($stack:tt)*]
        [($($l:literal)?) retry_until_failure($([$cl:literal])? $cop:ident $cargs:tt $(,)?)]
    ) => {
        $crate::__bt_nodes! { @push_unary $t $c $m $pool [$($params)*] [$($sb)*] [$($ab)*] [$($ops),*] [$($st),*] [$($od)*] [$($sd)*] [$($build)*] [$($stack)*] ($($l)?) "retry_until_failure" retry_until_failure none [($($cl)?) $cop $cargs] }
    };

    (@push_unary $t:tt $c:tt $m:ident $pool:tt [$($params:ident)*] [$($sb:tt)*] [$($ab:tt)*] [$($ops:ty),*] [$($st:ty),*] [$($od:tt)*] [$($sd:tt)*] [$($build:tt)*] [$($stack:tt)*] $l:tt $s:literal $op:ident $dt:ident $child:tt) => {
        $crate::__bt_frontend! {
            @walk $t $c $m $pool [$($params)*] [$($sb)*] [$($ab)*] [$($ops),*] [$($st),*]
            [$($od)*] [$($sd)*] [$($build)*]
            [(unary $l $s $op $dt [] []) $($stack)*]
            $child
        }
    };

    // =========================================================================
    // STATEFUL / PARAMETERIZED UNARY DECORATORS (`run_once`, `cooldown`, `retry`, `retry_ticks`, `repeat_n`)
    // =========================================================================
    (
        @walk $t:tt $c:tt $m:ident $pool:tt
        [$($params:ident)*] [$($sb:tt)*] [$($ab:tt)*]
        [$($ops:ty),* $(,)?] [$($st:ty),* $(,)?]
        [$($od:tt)*] [$($sd:tt)*] [$($build:tt)*] [$($stack:tt)*]
        [($($l:literal)?) run_once($([$cl:literal])? $cop:ident $cargs:tt $(,)?)]
    ) => {
        $crate::__bt_frontend! {
            @walk $t $c $m $pool [$($params)*] [$($sb)*] [$($ab)*]
            [$($ops),*] [$($st,)* ::core::option::Option<$crate::bt::BtStatus>]
            [$($od)*] [$($sd)* s] [$($build)* (run_once ())]
            [(unary ($($l)?) "run_once" run_once none [] [$($sd)*]) $($stack)*]
            [($($cl)?) $cop $cargs]
        }
    };

    (
        @walk $t:tt $c:tt $m:ident $pool:tt
        [$($params:ident)*] [$($sb:tt)*] [$($ab:tt)*]
        [$($ops:ty),* $(,)?] [$($st:ty),* $(,)?]
        [$($od:tt)*] [$($sd:tt)*] [$($build:tt)*] [$($stack:tt)*]
        [($($l:literal)?) cooldown($dur:expr, $([$cl:literal])? $cop:ident $cargs:tt $(,)?)]
    ) => {
        $crate::__bt_frontend! {
            @walk $t $c $m $pool [$($params)*] [$($sb)*] [$($ab)*]
            [$($ops),*] [$($st,)* (::std::time::Duration, ::core::option::Option<::std::time::Instant>)]
            [$($od)*] [$($sd)* s] [$($build)* (cooldown ($dur))]
            [(unary ($($l)?) "cooldown" cooldown cooldown [] [$($sd)*]) $($stack)*]
            [($($cl)?) $cop $cargs]
        }
    };

    (
        @walk $t:tt $c:tt $m:ident $pool:tt
        [$($params:ident)*] [$($sb:tt)*] [$($ab:tt)*]
        [$($ops:ty),* $(,)?] [$($st:ty),* $(,)?]
        [$($od:tt)*] [$($sd:tt)*] [$($build:tt)*] [$($stack:tt)*]
        [($($l:literal)?) retry($n:expr, $([$cl:literal])? $cop:ident $cargs:tt $(,)?)]
    ) => {
        $crate::__bt_frontend! {
            @walk $t $c $m $pool [$($params)*] [$($sb)*] [$($ab)*]
            [$($ops,)* usize] [$($st),*]
            [$($od)* o] [$($sd)*] [$($build)* (count ($n))]
            [(unary ($($l)?) "retry" retry ops_n [$($od)*] []) $($stack)*]
            [($($cl)?) $cop $cargs]
        }
    };

    (
        @walk $t:tt $c:tt $m:ident $pool:tt
        [$($params:ident)*] [$($sb:tt)*] [$($ab:tt)*]
        [$($ops:ty),* $(,)?] [$($st:ty),* $(,)?]
        [$($od:tt)*] [$($sd:tt)*] [$($build:tt)*] [$($stack:tt)*]
        [($($l:literal)?) retry_ticks($n:expr, $([$cl:literal])? $cop:ident $cargs:tt $(,)?)]
    ) => {
        $crate::__bt_frontend! {
            @walk $t $c $m $pool [$($params)*] [$($sb)*] [$($ab)*]
            [$($ops,)* usize] [$($st,)* usize]
            [$($od)* o] [$($sd)* s] [$($build)* (retry_ticks ($n))]
            [(unary ($($l)?) "retry_ticks" retry_ticks ops_n [$($od)*] [$($sd)*]) $($stack)*]
            [($($cl)?) $cop $cargs]
        }
    };

    (
        @walk $t:tt $c:tt $m:ident $pool:tt
        [$($params:ident)*] [$($sb:tt)*] [$($ab:tt)*]
        [$($ops:ty),* $(,)?] [$($st:ty),* $(,)?]
        [$($od:tt)*] [$($sd:tt)*] [$($build:tt)*] [$($stack:tt)*]
        [($($l:literal)?) repeat_n($n:expr, $([$cl:literal])? $cop:ident $cargs:tt $(,)?)]
    ) => {
        $crate::__bt_frontend! {
            @walk $t $c $m $pool [$($params)*] [$($sb)*] [$($ab)*]
            [$($ops,)* usize] [$($st),*]
            [$($od)* o] [$($sd)*] [$($build)* (count ($n))]
            [(unary ($($l)?) "repeat_n" repeat_n ops_n [$($od)*] []) $($stack)*]
            [($($cl)?) $cop $cargs]
        }
    };

    // =========================================================================
    // TOKIO ASYNC TIMERS & CONCURRENT COMPOSITES (`delay_async`, `timeout`, `parallel_*`)
    // =========================================================================
    (
        @walk $t:tt $c:tt $_m:ident $pool:tt
        [$($params:ident)*] [$($sb:tt)*] [$($ab:tt)*]
        [$($ops:ty),* $(,)?] [$($st:ty),* $(,)?]
        [$($od:tt)*] [$($sd:tt)*] [$($build:tt)*] [$($stack:tt)*]
        [($($l:literal)?) delay_async($dur:expr, $([$cl:literal])? $cop:ident $cargs:tt $(,)?)]
    ) => {
        $crate::__bt_frontend! {
            @walk $t $c async_only $pool [$($params)*] [$($sb)*] [$($ab)*]
            [$($ops,)* ::core::time::Duration] [$($st),*]
            [$($od)* o] [$($sd)*] [$($build)* (duration ($dur))]
            [(unary ($($l)?) "delay_async" delay_async ops_delay [$($od)*] []) $($stack)*]
            [($($cl)?) $cop $cargs]
        }
    };

    (
        @walk $t:tt $c:tt $_m:ident $pool:tt
        [$($params:ident)*] [$($sb:tt)*] [$($ab:tt)*]
        [$($ops:ty),* $(,)?] [$($st:ty),* $(,)?]
        [$($od:tt)*] [$($sd:tt)*] [$($build:tt)*] [$($stack:tt)*]
        [($($l:literal)?) timeout($dur:expr, $([$cl:literal])? $cop:ident $cargs:tt $(,)?)]
    ) => {
        $crate::__bt_frontend! {
            @walk $t $c async_only $pool
            [$($params)*] [$($sb)*] [$($ab)* __Bb: ::core::clone::Clone,]
            [$($ops,)* ::core::time::Duration] [$($st),*]
            [$($od)* o] [$($sd)*] [$($build)* (duration ($dur))]
            [(unary ($($l)?) "timeout" timeout ops_timeout [$($od)*] []) $($stack)*]
            [($($cl)?) $cop $cargs]
        }
    };

    (
        @walk $t:tt $c:tt $_m:ident [($F:ident, $T:ident, $U:ident) $($pool:tt)*]
        [$($params:ident)*] [$($sb:tt)*] [$($ab:tt)*]
        [$($ops:ty),* $(,)?] [$($st:ty),* $(,)?]
        [$($od:tt)*] [$($sd:tt)*] [$($build:tt)*] [$($stack:tt)*]
        [($($l:literal)?) parallel_join($k:expr, $split:expr, $merge:expr, $a:expr, $b:expr $(,)?)]
    ) => {
        $crate::__bt_frontend! {
            @pop $t $c async_only [$($pool)*]
            [$($params)* $F]
            [$($sb)*]
            [$($ab)* $F: $crate::bt::BtParallelJoinDispatch<__Bb, __Err>,]
            [$($ops,)* $F] [$($st),*]
            [$($od)* o] [$($sd)*]
            [$($build)* (parallel_join ($k, $split, $merge, $a, $b))]
            [$($stack)*]
            {pjoin ($($l)?) "parallel_join" [$($od)*]}
        }
    };

    (
        @walk $t:tt $c:tt $_m:ident $pool:tt
        [$($params:ident)*] [$($sb:tt)*] [$($ab:tt)*]
        [$($ops:ty),* $(,)?] [$($st:ty),* $(,)?]
        [$($od:tt)*] [$($sd:tt)*] [$($build:tt)*] [$($stack:tt)*]
        [($($l:literal)?) parallel_race([$( $([$bl:literal])? $bop:ident $ba:tt ),* $(,)?] $(,)?)]
    ) => {
        $crate::__bt_nodes! {
            @race_collect $t $c $pool
            [$($params)*] [$($sb)*] [$($ab)* __Bb: ::core::clone::Clone,]
            [$($ops),*] [$($st),*]
            [$($od)*] [$($sd)*] [$($build)*] [$($stack)*]
            ($($l)?) []
            [$( [($($bl)?) $bop $ba] )*]
        }
    };
    (
        @walk $t:tt $c:tt $_m:ident $pool:tt
        [$($params:ident)*] [$($sb:tt)*] [$($ab:tt)*]
        [$($ops:ty),* $(,)?] [$($st:ty),* $(,)?]
        [$($od:tt)*] [$($sd:tt)*] [$($build:tt)*] [$($stack:tt)*]
        [($($l:literal)?) parallel_race [$( $([$bl:literal])? $bop:ident $ba:tt ),* $(,)?]]
    ) => {
        $crate::__bt_nodes! {
            @race_collect $t $c $pool
            [$($params)*] [$($sb)*] [$($ab)* __Bb: ::core::clone::Clone,]
            [$($ops),*] [$($st),*]
            [$($od)*] [$($sd)*] [$($build)*] [$($stack)*]
            ($($l)?) []
            [$( [($($bl)?) $bop $ba] )*]
        }
    };

    (
        @race_collect $t:tt $c:tt $pool:tt
        [$($params:ident)*] [$($sb:tt)*] [$($ab:tt)*]
        [$($ops:ty),* $(,)?] [$($st:ty),* $(,)?]
        [$($od:tt)*] [$($sd:tt)*] [$($build:tt)*] [$($stack:tt)*]
        $l:tt [$($b_ods:tt)*]
        []
    ) => {
        $crate::__bt_frontend! {
            @pop $t $c async_only $pool
            [$($params)*] [$($sb)*] [$($ab)*]
            [$($ops),*] [$($st),*]
            [$($od)*] [$($sd)*] [$($build)*] [$($stack)*]
            {race $l "parallel_race" [$($b_ods)*]}
        }
    };
    (
        @race_collect $t:tt (($bb_ty:ty), ($err_ty:ty)) [($F:ident, $T:ident, $U:ident) $($pool:tt)*]
        [$($params:ident)*] [$($sb:tt)*] [$($ab:tt)*]
        [$($ops:ty),* $(,)?] [$($st:ty),* $(,)?]
        [$($od:tt)*] [$($sd:tt)*] [$($build:tt)*] [$($stack:tt)*]
        $l:tt [$($b_ods:tt)*]
        [[($($bl:literal)?) $bop:ident $ba:tt] $($rest:tt)*]
    ) => {
        $crate::__bt_nodes! {
            @race_collect $t (($bb_ty), ($err_ty)) [$($pool)*]
            [$($params)* $F] [$($sb)*]
            [$($ab)* $F: $crate::AsyncTransducer<__Bb, Out = $crate::bt::Tick<__Bb>, Err = __Err> + $crate::Describe,]
            [$($ops,)* $F] [$($st),*]
            [$($od)* o] [$($sd)*]
            [$($build)* (sub_async ($crate::__bt_internal!(@entry_async ($bb_ty), ($err_ty), $([$bl])? $bop $ba)))]
            [$($stack)*]
            $l [$($b_ods)* [$($od)*]]
            [$($rest)*]
        }
    };
    (
        @race_collect $t:tt $c:tt []
        [$($params:ident)*] [$($sb:tt)*] [$($ab:tt)*]
        [$($ops:ty),* $(,)?] [$($st:ty),* $(,)?]
        [$($od:tt)*] [$($sd:tt)*] [$($build:tt)*] [$($stack:tt)*]
        $l:tt [$($b_ods:tt)*]
        [$_next:tt $($rest:tt)*]
    ) => {
        ::core::compile_error!(
            "bt!: single behavior tree exceeded 64 closure/subtree slots; split subtrees with `sub(...)` or `sub_async(...)`"
        )
    };

    // =========================================================================
    // PREDICATE-GATED UNARY DECORATORS (`guard`, `repeat_while`, `repeat_until`, `do_while`)
    // =========================================================================
    (
        @walk $t:tt $c:tt $m:ident [($F:ident, $T:ident, $U:ident) $($pool:tt)*]
        [$($params:ident)*] [$($sb:tt)*] [$($ab:tt)*]
        [$($ops:ty),* $(,)?] [$($st:ty),* $(,)?]
        [$($od:tt)*] [$($sd:tt)*] [$($build:tt)*] [$($stack:tt)*]
        [($($l:literal)?) guard($pred:expr, $([$cl:literal])? $cop:ident $cargs:tt $(,)?)]
    ) => {
        $crate::__bt_nodes! { @push_pred_unary $t $c $m [$($pool)*] $F [$($params)*] [$($sb)*] [$($ab)*] [$($ops),*] [$($st),*] [$($od)*] [$($sd)*] [$($build)*] [$($stack)*] ($($l)?) "guard" guard ($pred) [($($cl)?) $cop $cargs] }
    };
    (
        @walk $t:tt $c:tt $m:ident [($F:ident, $T:ident, $U:ident) $($pool:tt)*]
        [$($params:ident)*] [$($sb:tt)*] [$($ab:tt)*]
        [$($ops:ty),* $(,)?] [$($st:ty),* $(,)?]
        [$($od:tt)*] [$($sd:tt)*] [$($build:tt)*] [$($stack:tt)*]
        [($($l:literal)?) repeat_while($pred:expr, $([$cl:literal])? $cop:ident $cargs:tt $(,)?)]
    ) => {
        $crate::__bt_nodes! { @push_pred_unary $t $c $m [$($pool)*] $F [$($params)*] [$($sb)*] [$($ab)*] [$($ops),*] [$($st),*] [$($od)*] [$($sd)*] [$($build)*] [$($stack)*] ($($l)?) "repeat_while" repeat_while ($pred) [($($cl)?) $cop $cargs] }
    };
    (
        @walk $t:tt $c:tt $m:ident [($F:ident, $T:ident, $U:ident) $($pool:tt)*]
        [$($params:ident)*] [$($sb:tt)*] [$($ab:tt)*]
        [$($ops:ty),* $(,)?] [$($st:ty),* $(,)?]
        [$($od:tt)*] [$($sd:tt)*] [$($build:tt)*] [$($stack:tt)*]
        [($($l:literal)?) repeat_until($pred:expr, $([$cl:literal])? $cop:ident $cargs:tt $(,)?)]
    ) => {
        $crate::__bt_nodes! { @push_pred_unary $t $c $m [$($pool)*] $F [$($params)*] [$($sb)*] [$($ab)*] [$($ops),*] [$($st),*] [$($od)*] [$($sd)*] [$($build)*] [$($stack)*] ($($l)?) "repeat_until" repeat_until ($pred) [($($cl)?) $cop $cargs] }
    };
    (
        @walk $t:tt $c:tt $m:ident [($F:ident, $T:ident, $U:ident) $($pool:tt)*]
        [$($params:ident)*] [$($sb:tt)*] [$($ab:tt)*]
        [$($ops:ty),* $(,)?] [$($st:ty),* $(,)?]
        [$($od:tt)*] [$($sd:tt)*] [$($build:tt)*] [$($stack:tt)*]
        [($($l:literal)?) do_while($([$cl:literal])? $cop:ident $cargs:tt, $pred:expr $(,)?)]
    ) => {
        $crate::__bt_nodes! { @push_pred_unary $t $c $m [$($pool)*] $F [$($params)*] [$($sb)*] [$($ab)*] [$($ops),*] [$($st),*] [$($od)*] [$($sd)*] [$($build)*] [$($stack)*] ($($l)?) "do_while" do_while ($pred) [($($cl)?) $cop $cargs] }
    };

    (@push_pred_unary $t:tt $c:tt $m:ident [$($pool:tt)*] $F:ident [$($params:ident)*] [$($sb:tt)*] [$($ab:tt)*] [$($ops:ty),*] [$($st:ty),*] [$($od:tt)*] [$($sd:tt)*] [$($build:tt)*] [$($stack:tt)*] $l:tt $s:literal $op:ident ($pred:expr) $child:tt) => {
        $crate::__bt_frontend! {
            @walk $t $c $m [$($pool)*]
            [$($params)* $F]
            [$($sb)* $F: ::core::ops::FnMut(&__Bb) -> bool,]
            [$($ab)* $F: ::core::ops::FnMut(&__Bb) -> bool + ::core::marker::Send,]
            [$($ops,)* $F] [$($st),*]
            [$($od)* o] [$($sd)*]
            [$($build)* (condition ($pred))]
            [(unary $l $s $op none [$($od)*] []) $($stack)*]
            $child
        }
    };

    // =========================================================================
    // BRANCHING & COMPOSITE LIST NODES
    // =========================================================================
    (
        @walk $t:tt $c:tt $m:ident [($F:ident, $T:ident, $U:ident) $($pool:tt)*]
        [$($params:ident)*] [$($sb:tt)*] [$($ab:tt)*]
        [$($ops:ty),* $(,)?] [$($st:ty),* $(,)?]
        [$($od:tt)*] [$($sd:tt)*] [$($build:tt)*] [$($stack:tt)*]
        [($($l:literal)?) decision(
            $pred:expr,
            $([$l1:literal])? $op1:ident $a1:tt,
            $([$l2:literal])? $op2:ident $a2:tt $(,)?
        )]
    ) => {
        $crate::__bt_frontend! {
            @walk $t $c $m [$($pool)*]
            [$($params)* $F]
            [$($sb)* $F: ::core::ops::FnMut(&__Bb) -> bool,]
            [$($ab)* $F: ::core::ops::FnMut(&__Bb) -> bool + ::core::marker::Send,]
            [$($ops,)* $F] [$($st),*]
            [$($od)* o] [$($sd)*]
            [$($build)* (condition ($pred))]
            [(list ($($l)?) "decision" decision none [$($od)*] [] [] [[($($l2)?) $op2 $a2]]) $($stack)*]
            [($($l1)?) $op1 $a1]
        }
    };

    // `switch(key_fn, { pat => node, ... }, default)`
    (
        @walk $t:tt $c:tt $m:ident [($F:ident, $T:ident, $U:ident) $($pool:tt)*]
        [$($params:ident)*] [$($sb:tt)*] [$($ab:tt)*]
        [$($ops:ty),* $(,)?] [$($st:ty),* $(,)?]
        [$($od:tt)*] [$($sd:tt)*] [$($build:tt)*] [$($stack:tt)*]
        [($($l:literal)?) switch(
            $key_fn:expr,
            {},
            $([$dl:literal])? $dop:ident $da:tt $(,)?
        )]
    ) => {
        $crate::__bt_frontend! {
            @walk $t $c $m [$($pool)*]
            [$($params)* $F]
            [$($sb)* $F: $crate::bt::BtKeyDispatch<__Bb>,]
            [$($ab)* $F: $crate::bt::BtKeyDispatch<__Bb> + ::core::marker::Send,]
            [$($ops,)* $F] [$($st),*]
            [$($od)* o] [$($sd)*]
            [$($build)* (switch_fn ($key_fn, |_| ::core::primitive::usize::MAX))]
            [(switch_def ($($l)?) "switch" [$($od)*] []) $($stack)*]
            [($($dl)?) $dop $da]
        }
    };
    (
        @walk $t:tt $c:tt $m:ident [($F:ident, $T:ident, $U:ident) $($pool:tt)*]
        [$($params:ident)*] [$($sb:tt)*] [$($ab:tt)*]
        [$($ops:ty),* $(,)?] [$($st:ty),* $(,)?]
        [$($od:tt)*] [$($sd:tt)*] [$($build:tt)*] [$($stack:tt)*]
        [($($l:literal)?) switch(
            $key_fn:expr,
            {
                $p1:pat => $([$al1:literal])? $aop1:ident $aa1:tt
                $(, $pr:pat => $([$alr:literal])? $aopr:ident $aar:tt)* $(,)?
            },
            $([$dl:literal])? $dop:ident $da:tt $(,)?
        )]
    ) => {
        $crate::__bt_frontend! {
            @walk $t $c $m [$($pool)*]
            [$($params)* $F]
            [$($sb)* $F: $crate::bt::BtKeyDispatch<__Bb>,]
            [$($ab)* $F: $crate::bt::BtKeyDispatch<__Bb> + ::core::marker::Send,]
            [$($ops,)* $F] [$($st),*]
            [$($od)* o] [$($sd)*]
            [$($build)* (switch_fn (
                $key_fn,
                |__key| $crate::__bt_codegen!(@match_idx __key (0usize) [($p1) $(($pr))*])
            ))]
            [(switch ($($l)?) "switch" [$($od)*] [] [$( [($($alr)?) $aopr $aar] )*] [($($dl)?) $dop $da]) $($stack)*]
            [($($al1)?) $aop1 $aa1]
        }
    };

    // `sequence [...]`, `fallback [...]`, `selector [...]`
    (
        @walk $t:tt $c:tt $m:ident $pool:tt [$($params:ident)*] [$($sb:tt)*] [$($ab:tt)*]
        [$($ops:ty),* $(,)?] [$($st:ty),* $(,)?] [$($od:tt)*] [$($sd:tt)*] [$($build:tt)*] [$($stack:tt)*]
        [($($l:literal)?) sequence $children:tt]
    ) => {
        $crate::__bt_nodes! { @push_list $t $c $m $pool [$($params)*] [$($sb)*] [$($ab)*] [$($ops),*] [$($st),*] [$($od)*] [$($sd)*] [$($build)*] [$($stack)*] ($($l)?) "sequence" sequence none [] [] $children }
    };
    (
        @walk $t:tt $c:tt $m:ident $pool:tt [$($params:ident)*] [$($sb:tt)*] [$($ab:tt)*]
        [$($ops:ty),* $(,)?] [$($st:ty),* $(,)?] [$($od:tt)*] [$($sd:tt)*] [$($build:tt)*] [$($stack:tt)*]
        [($($l:literal)?) fallback $children:tt]
    ) => {
        $crate::__bt_nodes! { @push_list $t $c $m $pool [$($params)*] [$($sb)*] [$($ab)*] [$($ops),*] [$($st),*] [$($od)*] [$($sd)*] [$($build)*] [$($stack)*] ($($l)?) "fallback" fallback none [] [] $children }
    };
    (
        @walk $t:tt $c:tt $m:ident $pool:tt [$($params:ident)*] [$($sb:tt)*] [$($ab:tt)*]
        [$($ops:ty),* $(,)?] [$($st:ty),* $(,)?] [$($od:tt)*] [$($sd:tt)*] [$($build:tt)*] [$($stack:tt)*]
        [($($l:literal)?) selector $children:tt]
    ) => {
        $crate::__bt_nodes! { @push_list $t $c $m $pool [$($params)*] [$($sb)*] [$($ab)*] [$($ops),*] [$($st),*] [$($od)*] [$($sd)*] [$($build)*] [$($stack)*] ($($l)?) "selector" fallback none [] [] $children }
    };

    // `sequence_mem [...]`, `fallback_mem [...]`
    (
        @walk $t:tt $c:tt $m:ident $pool:tt [$($params:ident)*] [$($sb:tt)*] [$($ab:tt)*]
        [$($ops:ty),* $(,)?] [$($st:ty),* $(,)?] [$($od:tt)*] [$($sd:tt)*] [$($build:tt)*] [$($stack:tt)*]
        [($($l:literal)?) sequence_mem $children:tt]
    ) => {
        $crate::__bt_nodes! { @push_list $t $c $m $pool [$($params)*] [$($sb)*] [$($ab)*] [$($ops),*] [$($st,)* usize] [$($od)*] [$($sd)* s] [$($build)* (mem_slot ())] [$($stack)*] ($($l)?) "sequence_mem" sequence_mem none [] [$($sd)*] $children }
    };
    (
        @walk $t:tt $c:tt $m:ident $pool:tt [$($params:ident)*] [$($sb:tt)*] [$($ab:tt)*]
        [$($ops:ty),* $(,)?] [$($st:ty),* $(,)?] [$($od:tt)*] [$($sd:tt)*] [$($build:tt)*] [$($stack:tt)*]
        [($($l:literal)?) fallback_mem $children:tt]
    ) => {
        $crate::__bt_nodes! { @push_list $t $c $m $pool [$($params)*] [$($sb)*] [$($ab)*] [$($ops),*] [$($st,)* usize] [$($od)*] [$($sd)* s] [$($build)* (mem_slot ())] [$($stack)*] ($($l)?) "fallback_mem" fallback_mem none [] [$($sd)*] $children }
    };

    // `sequence_threshold(k, [...])`
    (
        @walk $t:tt $c:tt $m:ident $pool:tt [$($params:ident)*] [$($sb:tt)*] [$($ab:tt)*]
        [$($ops:ty),* $(,)?] [$($st:ty),* $(,)?] [$($od:tt)*] [$($sd:tt)*] [$($build:tt)*] [$($stack:tt)*]
        [($($l:literal)?) sequence_threshold($k:expr, [$( $([$cl:literal])? $cop:ident $ca:tt ),* $(,)?] $(,)?)]
    ) => {
        $crate::__bt_nodes! {
            @push_list $t $c $m $pool [$($params)*] [$($sb)*] [$($ab)*]
            [$($ops,)* usize] [$($st),*]
            [$($od)* o] [$($sd)*]
            [$($build)* (threshold ($k, 0usize $(+ $crate::__bt_codegen!(@one $cop))*))]
            [$($stack)*]
            ($($l)?) "sequence_threshold" sequence_threshold ops_k [$($od)*] []
            [$( $([$cl])? $cop $ca ),*]
        }
    };

    // `random_fallback(rng, [...])`
    (
        @walk $t:tt $c:tt $m:ident [($F:ident, $T:ident, $U:ident) $($pool:tt)*]
        [$($params:ident)*] [$($sb:tt)*] [$($ab:tt)*]
        [$($ops:ty),* $(,)?] [$($st:ty),* $(,)?] [$($od:tt)*] [$($sd:tt)*] [$($build:tt)*] [$($stack:tt)*]
        [($($l:literal)?) random_fallback($rng:expr, $children:tt $(,)?)]
    ) => {
        $crate::__bt_nodes! {
            @push_list $t $c $m [$($pool)*]
            [$($params)* $F]
            [$($sb)* $F: ::core::ops::FnMut(usize) -> usize,]
            [$($ab)* $F: ::core::ops::FnMut(usize) -> usize + ::core::marker::Send,]
            [$($ops,)* $F] [$($st),*]
            [$($od)* o] [$($sd)*]
            [$($build)* (rng ($rng))]
            [$($stack)*]
            ($($l)?) "random_fallback" random_fallback none [$($od)*] []
            $children
        }
    };

    // Generic list splitter helper (empty vs non-empty `[...]`)
    (
        @push_list $t:tt $c:tt $m:ident $pool:tt [$($params:ident)*] [$($sb:tt)*] [$($ab:tt)*]
        [$($ops:ty),* $(,)?] [$($st:ty),* $(,)?] [$($od:tt)*] [$($sd:tt)*] [$($build:tt)*] [$($stack:tt)*]
        $l:tt $s:literal $op:ident $dt:ident $fod:tt $fsd:tt []
    ) => {
        $crate::__bt_frontend! {
            @pop $t $c $m $pool [$($params)*] [$($sb)*] [$($ab)*] [$($ops),*] [$($st),*]
            [$($od)*] [$($sd)*] [$($build)*] [$($stack)*]
            {list $l $s $op $dt $fod $fsd []}
        }
    };
    (
        @push_list $t:tt $c:tt $m:ident $pool:tt [$($params:ident)*] [$($sb:tt)*] [$($ab:tt)*]
        [$($ops:ty),* $(,)?] [$($st:ty),* $(,)?] [$($od:tt)*] [$($sd:tt)*] [$($build:tt)*] [$($stack:tt)*]
        $l:tt $s:literal $op:ident $dt:ident $fod:tt $fsd:tt
        [$([$fl:literal])? $fop:ident $fa:tt $(, $([$rl:literal])? $rop:ident $ra:tt)* $(,)?]
    ) => {
        $crate::__bt_frontend! {
            @walk $t $c $m $pool [$($params)*] [$($sb)*] [$($ab)*] [$($ops),*] [$($st),*]
            [$($od)*] [$($sd)*] [$($build)*]
            [(list $l $s $op $dt $fod $fsd [] [$( [($($rl)?) $rop $ra] )*]) $($stack)*]
            [($($fl)?) $fop $fa]
        }
    };

    // Pool exhaustion & unknown operator diagnostics
    (
        @walk $t:tt $c:tt $m:ident []
        [$($params:ident)*] [$($sb:tt)*] [$($ab:tt)*]
        [$($ops:ty),* $(,)?] [$($st:ty),* $(,)?]
        [$($od:tt)*] [$($sd:tt)*] [$($build:tt)*] [$($stack:tt)*]
        $node:tt
    ) => {
        ::core::compile_error!(
            "bt!: single behavior tree exceeded 64 closure/subtree slots; split subtrees with `sub(...)` or `sub_async(...)`"
        )
    };
    (
        @walk $t:tt $c:tt $m:ident $pool:tt
        [$($params:ident)*] [$($sb:tt)*] [$($ab:tt)*]
        [$($ops:ty),* $(,)?] [$($st:ty),* $(,)?]
        [$($od:tt)*] [$($sd:tt)*] [$($build:tt)*] [$($stack:tt)*]
        [($($l:literal)?) $unknown:ident $args:tt]
    ) => {
        ::core::compile_error!(::core::concat!(
            "bt!: unknown behavior tree node or invalid arguments: `",
            ::core::stringify!($unknown $args),
            "`"
        ))
    };
}
