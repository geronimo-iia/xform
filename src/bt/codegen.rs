//! Unified sync/async tree evaluator for [`bt!`](crate::bt!) IR nodes.

/// Evaluates Behavior Tree IR nodes inside `__Bt::__tick_sync` and `__Bt::__tick_async`.
#[doc(hidden)]
#[macro_export]
macro_rules! __bt_codegen {
    (@one $_x:tt) => { 1usize };

    // Pattern-index matcher for `switch` call-site dispatcher
    (@match_idx $key:ident ($idx:expr) []) => {
        ::core::primitive::usize::MAX
    };
    (@match_idx $key:ident ($idx:expr) [($p:pat) $($rest:tt)*]) => {
        if ::core::matches!($key, $p) {
            $idx
        } else {
            $crate::__bt_codegen!(@match_idx $key ($idx + 1usize) [$($rest)*])
        }
    };

    // Index-based dispatch helper for `switch` arms + default
    (@eval_switch $exec:ident $self:ident $bb:ident $pick:ident ($idx:expr) [] $def:tt) => {
        $crate::__bt_codegen!(@eval $exec $self $bb $def)
    };
    (@eval_switch $exec:ident $self:ident $bb:ident $pick:ident ($idx:expr) [$head:tt $($tail:tt)*] $def:tt) => {
        if $pick == $idx {
            $crate::__bt_codegen!(@eval $exec $self $bb $head)
        } else {
            $crate::__bt_codegen!(@eval_switch $exec $self $bb $pick ($idx + 1usize) [$($tail)*] $def)
        }
    };

    // Index-based dispatch helper for `random_fallback` (zero heap allocation)
    (@eval_idx $exec:ident $self:ident $bb:ident $pick:ident ($idx:expr) []) => {
        $crate::bt::BtStatus::Failure
    };
    (@eval_idx $exec:ident $self:ident $bb:ident $pick:ident ($idx:expr) [$head:tt $($tail:tt)*]) => {
        if $pick == $idx {
            $crate::__bt_codegen!(@eval $exec $self $bb $head)
        } else {
            $crate::__bt_codegen!(@eval_idx $exec $self $bb $pick ($idx + 1usize) [$($tail)*])
        }
    };

    // =========================================================================
    // LEAVES (`sync` AND `async`)
    // =========================================================================
    (@eval $exec:ident $self:ident $bb:ident {leaf $l:tt $s:literal $dk:ident $od:tt $sd:tt condition}) => {{
        $crate::__xform_describe!(@trace_stage $l $s);
        let __ok = ($crate::__xform_slot!($self.0.ops, $od))(&$bb);
        if __ok {
            $crate::bt::BtStatus::Success
        } else {
            $crate::bt::BtStatus::Failure
        }
    }};

    (@eval $exec:ident $self:ident $bb:ident {leaf $l:tt $s:literal $dk:ident $od:tt $sd:tt action}) => {{
        $crate::__xform_describe!(@trace_stage $l $s);
        ($crate::__xform_slot!($self.0.ops, $od))(&mut $bb)
    }};

    (@eval $exec:ident $self:ident $bb:ident {leaf $l:tt $s:literal $dk:ident $od:tt $sd:tt try_action}) => {{
        $crate::__xform_describe!(@trace_stage $l $s);
        match ($crate::__xform_slot!($self.0.ops, $od))(&mut $bb) {
            ::core::result::Result::Ok(__status) => __status,
            ::core::result::Result::Err(__err) => {
                $crate::__xform_describe!(@trace_error $l $s);
                return ::core::result::Result::Err(__err);
            }
        }
    }};

    (@eval async $self:ident $bb:ident {leaf $l:tt $s:literal $dk:ident $od:tt $sd:tt action_async}) => {{
        $crate::__xform_describe!(@trace_stage $l $s);
        let __tick: $crate::bt::Tick<_> = ::core::convert::Into::into(
            {
                let __fut = ($crate::__xform_slot!($self.0.ops, $od))($bb);
                __fut
            }
            .await,
        );
        $bb = __tick.ctx;
        __tick.status
    }};

    (@eval async $self:ident $bb:ident {leaf $l:tt $s:literal $dk:ident $od:tt $sd:tt try_action_async}) => {{
        $crate::__xform_describe!(@trace_stage $l $s);
        match {
            let __fut = ($crate::__xform_slot!($self.0.ops, $od))($bb);
            __fut
        }
        .await
        {
            ::core::result::Result::Ok(__out) => {
                let __tick: $crate::bt::Tick<_> = ::core::convert::Into::into(__out);
                $bb = __tick.ctx;
                __tick.status
            }
            ::core::result::Result::Err(__err) => {
                $crate::__xform_describe!(@trace_error $l $s);
                return ::core::result::Result::Err(__err);
            }
        }
    }};

    (@eval sync $self:ident $bb:ident {leaf $l:tt $s:literal $dk:ident $od:tt $sd:tt sub}) => {{
        $crate::__xform_describe!(@trace_stage $l $s);
        let mut __out: ::core::option::Option<$crate::bt::Tick<_>> = ::core::option::Option::None;
        let _ = $crate::SyncTransducer::push_sync(
            &mut ($crate::__xform_slot!($self.0.ops, $od)),
            $bb,
            |__t| {
                __out = ::core::option::Option::Some(__t);
                ::core::result::Result::Ok(::core::ops::ControlFlow::Continue(()))
            },
        )?;
        let ::core::option::Option::Some(__tick) = __out else {
            ::core::panic!("bt!: `sub(...)` transducer must emit one Tick<B> per input");
        };
        $bb = __tick.ctx;
        __tick.status
    }};

    (@eval async $self:ident $bb:ident {leaf $l:tt $s:literal $dk:ident $od:tt $sd:tt sub}) => {{
        $crate::__bt_codegen!(@eval_sub_async $self $bb $l $s $od)
    }};
    (@eval async $self:ident $bb:ident {leaf $l:tt $s:literal $dk:ident $od:tt $sd:tt sub_async}) => {{
        $crate::__bt_codegen!(@eval_sub_async $self $bb $l $s $od)
    }};
    (@eval_sub_async $self:ident $bb:ident $l:tt $s:literal $od:tt) => {{
        $crate::__xform_describe!(@trace_stage $l $s);
        let mut __out: ::core::option::Option<$crate::bt::Tick<_>> = ::core::option::Option::None;
        let _ = $crate::AsyncTransducer::push_async(
            &mut ($crate::__xform_slot!($self.0.ops, $od)),
            $bb,
            |__t| {
                __out = ::core::option::Option::Some(__t);
                ::core::future::ready(::core::result::Result::Ok(::core::ops::ControlFlow::Continue(())))
            },
        )
        .await?;
        let ::core::option::Option::Some(__tick) = __out else {
            ::core::panic!("bt!: `sub(...)` / `sub_async(...)` transducer must emit one Tick<B> per input");
        };
        $bb = __tick.ctx;
        __tick.status
    }};

    // =========================================================================
    // DECORATORS, RETRIES & LOOPS
    // =========================================================================
    (@eval $exec:ident $self:ident $bb:ident {unary $l:tt $s:literal invert $dt:ident $od:tt $sd:tt $child:tt}) => {{
        $crate::__xform_describe!(@trace_stage $l $s);
        $crate::bt::BtStatus::invert($crate::__bt_codegen!(@eval $exec $self $bb $child))
    }};

    (@eval $exec:ident $self:ident $bb:ident {unary $l:tt $s:literal force_success $dt:ident $od:tt $sd:tt $child:tt}) => {{
        $crate::__xform_describe!(@trace_stage $l $s);
        match $crate::__bt_codegen!(@eval $exec $self $bb $child) {
            $crate::bt::BtStatus::Running => $crate::bt::BtStatus::Running,
            $crate::bt::BtStatus::Success | $crate::bt::BtStatus::Failure => {
                $crate::bt::BtStatus::Success
            }
        }
    }};

    (@eval $exec:ident $self:ident $bb:ident {unary $l:tt $s:literal force_failure $dt:ident $od:tt $sd:tt $child:tt}) => {{
        $crate::__xform_describe!(@trace_stage $l $s);
        match $crate::__bt_codegen!(@eval $exec $self $bb $child) {
            $crate::bt::BtStatus::Running => $crate::bt::BtStatus::Running,
            $crate::bt::BtStatus::Success | $crate::bt::BtStatus::Failure => {
                $crate::bt::BtStatus::Failure
            }
        }
    }};

    (@eval $exec:ident $self:ident $bb:ident {unary $l:tt $s:literal guard $dt:ident $od:tt $sd:tt $child:tt}) => {{
        $crate::__xform_describe!(@trace_stage $l $s);
        let __ok = ($crate::__xform_slot!($self.0.ops, $od))(&$bb);
        if __ok {
            $crate::__bt_codegen!(@eval $exec $self $bb $child)
        } else {
            $crate::bt::BtStatus::Success
        }
    }};

    (@eval $exec:ident $self:ident $bb:ident {unary $l:tt $s:literal run_once $dt:ident $od:tt $sd:tt $child:tt}) => {{
        $crate::__xform_describe!(@trace_stage $l $s);
        let __cached = $crate::__xform_slot!($self.0.state, $sd);
        if let ::core::option::Option::Some(__st) = __cached {
            __st
        } else {
            let __st = $crate::__bt_codegen!(@eval $exec $self $bb $child);
            if !::core::matches!(__st, $crate::bt::BtStatus::Running) {
                $crate::__xform_slot!($self.0.state, $sd) = ::core::option::Option::Some(__st);
            }
            __st
        }
    }};

    (@eval $exec:ident $self:ident $bb:ident {unary $l:tt $s:literal cooldown $dt:ident $od:tt $sd:tt $child:tt}) => {{
        $crate::__xform_describe!(@trace_stage $l $s);
        let __ready = {
            let (__dur, __last) = &($crate::__xform_slot!($self.0.state, $sd));
            match *__last {
                ::core::option::Option::Some(__t) => {
                    $crate::__private::now_instant().saturating_duration_since(__t) >= *__dur
                }
                ::core::option::Option::None => true,
            }
        };
        if !__ready {
            $crate::bt::BtStatus::Failure
        } else {
            let __st = $crate::__bt_codegen!(@eval $exec $self $bb $child);
            if ::core::matches!(__st, $crate::bt::BtStatus::Success) {
                ($crate::__xform_slot!($self.0.state, $sd)).1 =
                    ::core::option::Option::Some($crate::__private::now_instant());
            }
            __st
        }
    }};

    (@eval $exec:ident $self:ident $bb:ident {unary $l:tt $s:literal retry $dt:ident $od:tt $sd:tt $child:tt}) => {{
        $crate::__xform_describe!(@trace_stage $l $s);
        let __max: usize = $crate::__xform_slot!($self.0.ops, $od);
        let mut __status = $crate::bt::BtStatus::Failure;
        for _ in 0..__max {
            __status = $crate::__bt_codegen!(@eval $exec $self $bb $child);
            if !::core::matches!(__status, $crate::bt::BtStatus::Failure) {
                break;
            }
        }
        __status
    }};

    (@eval $exec:ident $self:ident $bb:ident {unary $l:tt $s:literal retry_ticks $dt:ident $od:tt $sd:tt $child:tt}) => {{
        $crate::__xform_describe!(@trace_stage $l $s);
        let __max: usize = $crate::__xform_slot!($self.0.ops, $od);
        if __max == 0 {
            $crate::bt::BtStatus::Failure
        } else {
            let __st = $crate::__bt_codegen!(@eval $exec $self $bb $child);
            match __st {
                $crate::bt::BtStatus::Success => {
                    $crate::__xform_slot!($self.0.state, $sd) = 0;
                    $crate::bt::BtStatus::Success
                }
                $crate::bt::BtStatus::Running => $crate::bt::BtStatus::Running,
                $crate::bt::BtStatus::Failure => {
                    let __attempts = &mut ($crate::__xform_slot!($self.0.state, $sd));
                    *__attempts += 1;
                    if *__attempts >= __max {
                        *__attempts = 0;
                        $crate::bt::BtStatus::Failure
                    } else {
                        $crate::bt::BtStatus::Running
                    }
                }
            }
        }
    }};

    (@eval $exec:ident $self:ident $bb:ident {unary $l:tt $s:literal retry_until_success $dt:ident $od:tt $sd:tt $child:tt}) => {{
        $crate::__xform_describe!(@trace_stage $l $s);
        loop {
            let __st = $crate::__bt_codegen!(@eval $exec $self $bb $child);
            if !::core::matches!(__st, $crate::bt::BtStatus::Failure) {
                break __st;
            }
        }
    }};

    (@eval $exec:ident $self:ident $bb:ident {unary $l:tt $s:literal retry_until_failure $dt:ident $od:tt $sd:tt $child:tt}) => {{
        $crate::__xform_describe!(@trace_stage $l $s);
        loop {
            let __st = $crate::__bt_codegen!(@eval $exec $self $bb $child);
            if !::core::matches!(__st, $crate::bt::BtStatus::Success) {
                break __st;
            }
        }
    }};

    (@eval $exec:ident $self:ident $bb:ident {unary $l:tt $s:literal repeat_n $dt:ident $od:tt $sd:tt $child:tt}) => {{
        $crate::__xform_describe!(@trace_stage $l $s);
        let __n: usize = $crate::__xform_slot!($self.0.ops, $od);
        let mut __status = $crate::bt::BtStatus::Success;
        for _ in 0..__n {
            __status = $crate::__bt_codegen!(@eval $exec $self $bb $child);
            if !::core::matches!(__status, $crate::bt::BtStatus::Success) {
                break;
            }
        }
        __status
    }};

    (@eval $exec:ident $self:ident $bb:ident {unary $l:tt $s:literal repeat_while $dt:ident $od:tt $sd:tt $child:tt}) => {{
        $crate::__xform_describe!(@trace_stage $l $s);
        let mut __status = $crate::bt::BtStatus::Success;
        while {
            let __keep = ($crate::__xform_slot!($self.0.ops, $od))(&$bb);
            __keep
        } {
            __status = $crate::__bt_codegen!(@eval $exec $self $bb $child);
            if !::core::matches!(__status, $crate::bt::BtStatus::Success) {
                break;
            }
        }
        __status
    }};

    (@eval $exec:ident $self:ident $bb:ident {unary $l:tt $s:literal repeat_until $dt:ident $od:tt $sd:tt $child:tt}) => {{
        $crate::__xform_describe!(@trace_stage $l $s);
        let mut __status = $crate::bt::BtStatus::Success;
        while {
            let __stop = ($crate::__xform_slot!($self.0.ops, $od))(&$bb);
            !__stop
        } {
            __status = $crate::__bt_codegen!(@eval $exec $self $bb $child);
            if !::core::matches!(__status, $crate::bt::BtStatus::Success) {
                break;
            }
        }
        __status
    }};

    (@eval $exec:ident $self:ident $bb:ident {unary $l:tt $s:literal do_while $dt:ident $od:tt $sd:tt $child:tt}) => {{
        $crate::__xform_describe!(@trace_stage $l $s);
        let mut __status;
        loop {
            __status = $crate::__bt_codegen!(@eval $exec $self $bb $child);
            if !::core::matches!(__status, $crate::bt::BtStatus::Success) {
                break;
            }
            let __keep = ($crate::__xform_slot!($self.0.ops, $od))(&$bb);
            if !__keep {
                break;
            }
        }
        __status
    }};

    // =========================================================================
    // COMPOSITES (`sequence`, `fallback`, `decision`, `*_mem`, `threshold`, `random`, `switch`)
    // =========================================================================
    (@eval $exec:ident $self:ident $bb:ident {list $l:tt $s:literal sequence $dt:ident $od:tt $sd:tt [$($child:tt)*]}) => {{
        $crate::__xform_describe!(@trace_stage $l $s);
        let mut __status = $crate::bt::BtStatus::Success;
        $(
            if ::core::matches!(__status, $crate::bt::BtStatus::Success) {
                __status = $crate::__bt_codegen!(@eval $exec $self $bb $child);
            }
        )*
        __status
    }};

    (@eval $exec:ident $self:ident $bb:ident {list $l:tt $s:literal fallback $dt:ident $od:tt $sd:tt [$($child:tt)*]}) => {{
        $crate::__xform_describe!(@trace_stage $l $s);
        let mut __status = $crate::bt::BtStatus::Failure;
        $(
            if ::core::matches!(__status, $crate::bt::BtStatus::Failure) {
                __status = $crate::__bt_codegen!(@eval $exec $self $bb $child);
            }
        )*
        __status
    }};

    (@eval $exec:ident $self:ident $bb:ident {list $l:tt $s:literal sequence_mem $dt:ident $od:tt $sd:tt [$($child:tt)*]}) => {{
        $crate::__xform_describe!(@trace_stage $l $s);
        let __start: usize = $crate::__xform_slot!($self.0.state, $sd);
        let mut __idx: usize = 0;
        let mut __status = $crate::bt::BtStatus::Success;
        $(
            if __idx >= __start && ::core::matches!(__status, $crate::bt::BtStatus::Success) {
                __status = $crate::__bt_codegen!(@eval $exec $self $bb $child);
                if ::core::matches!(__status, $crate::bt::BtStatus::Running) {
                    $crate::__xform_slot!($self.0.state, $sd) = __idx;
                }
            }
            __idx += 1;
        )*
        let _ = __idx;
        if !::core::matches!(__status, $crate::bt::BtStatus::Running) {
            $crate::__xform_slot!($self.0.state, $sd) = 0;
        }
        __status
    }};

    (@eval $exec:ident $self:ident $bb:ident {list $l:tt $s:literal fallback_mem $dt:ident $od:tt $sd:tt [$($child:tt)*]}) => {{
        $crate::__xform_describe!(@trace_stage $l $s);
        let __start: usize = $crate::__xform_slot!($self.0.state, $sd);
        let mut __idx: usize = 0;
        let mut __status = $crate::bt::BtStatus::Failure;
        $(
            if __idx >= __start && ::core::matches!(__status, $crate::bt::BtStatus::Failure) {
                __status = $crate::__bt_codegen!(@eval $exec $self $bb $child);
                if ::core::matches!(__status, $crate::bt::BtStatus::Running) {
                    $crate::__xform_slot!($self.0.state, $sd) = __idx;
                }
            }
            __idx += 1;
        )*
        let _ = __idx;
        if !::core::matches!(__status, $crate::bt::BtStatus::Running) {
            $crate::__xform_slot!($self.0.state, $sd) = 0;
        }
        __status
    }};

    (@eval $exec:ident $self:ident $bb:ident {list $l:tt $s:literal sequence_threshold $dt:ident $od:tt $sd:tt [$($child:tt)*]}) => {{
        $crate::__xform_describe!(@trace_stage $l $s);
        let __k: usize = $crate::__xform_slot!($self.0.ops, $od);
        let __total: usize = 0usize $(+ $crate::__bt_codegen!(@one $child))*;
        let mut __succ: usize = 0;
        let mut __rem: usize = __total;
        let mut __status = $crate::bt::BtStatus::Failure;
        let mut __done = false;
        $(
            if !__done {
                let __child_st = $crate::__bt_codegen!(@eval $exec $self $bb $child);
                __rem -= 1;
                match __child_st {
                    $crate::bt::BtStatus::Success => {
                        __succ += 1;
                        if __succ >= __k {
                            __status = $crate::bt::BtStatus::Success;
                            __done = true;
                        }
                    }
                    $crate::bt::BtStatus::Failure => {
                        if __succ + __rem < __k {
                            __status = $crate::bt::BtStatus::Failure;
                            __done = true;
                        }
                    }
                    $crate::bt::BtStatus::Running => {
                        __status = $crate::bt::BtStatus::Running;
                        __done = true;
                    }
                }
            }
        )*
        let _ = (__succ, __rem, __done);
        __status
    }};

    (@eval $exec:ident $self:ident $bb:ident {list $l:tt $s:literal random_fallback $dt:ident $od:tt $sd:tt [$($child:tt)*]}) => {{
        $crate::__xform_describe!(@trace_stage $l $s);
        const __N: usize = 0usize $(+ $crate::__bt_codegen!(@one $child))*;
        let mut __order: [usize; __N] = ::core::array::from_fn(|__i| __i);
        {
            let __rng = &mut ($crate::__xform_slot!($self.0.ops, $od));
            let mut __i = __N;
            while __i > 1 {
                let __j = (__rng)(__i) % __i;
                __i -= 1;
                __order.swap(__i, __j);
            }
        }
        let mut __status = $crate::bt::BtStatus::Failure;
        for __pick in __order {
            if !::core::matches!(__status, $crate::bt::BtStatus::Failure) {
                break;
            }
            __status = $crate::__bt_codegen!(@eval_idx $exec $self $bb __pick (0usize) [$($child)*]);
        }
        __status
    }};

    (@eval $exec:ident $self:ident $bb:ident {list $l:tt $s:literal decision $dt:ident $od:tt $sd:tt [$ok_node:tt $err_node:tt]}) => {{
        $crate::__xform_describe!(@trace_stage $l $s);
        let __ok = ($crate::__xform_slot!($self.0.ops, $od))(&$bb);
        if __ok {
            $crate::__bt_codegen!(@eval $exec $self $bb $ok_node)
        } else {
            $crate::__bt_codegen!(@eval $exec $self $bb $err_node)
        }
    }};

    (@eval $exec:ident $self:ident $bb:ident {switch $l:tt $s:literal $od:tt [$($arm:tt)*] $def:tt}) => {{
        $crate::__xform_describe!(@trace_stage $l $s);
        let __arm_idx: usize = $crate::bt::BtKeyDispatch::select(
            &mut ($crate::__xform_slot!($self.0.ops, $od)),
            &$bb,
        );
        $crate::__bt_codegen!(@eval_switch $exec $self $bb __arm_idx (0usize) [$($arm)*] $def)
    }};

    // Delegate Tokio-specific async IR nodes to `__bt_codegen_tokio!`
    (@eval async $self:ident $bb:ident {unary $l:tt $s:literal delay_async $dt:ident $od:tt $sd:tt $child:tt}) => {
        $crate::__bt_codegen_tokio!(@eval $self $bb {unary $l $s delay_async $dt $od $sd $child})
    };
    (@eval async $self:ident $bb:ident {unary $l:tt $s:literal timeout $dt:ident $od:tt $sd:tt $child:tt}) => {
        $crate::__bt_codegen_tokio!(@eval $self $bb {unary $l $s timeout $dt $od $sd $child})
    };
    (@eval async $self:ident $bb:ident {race $l:tt $s:literal $ods:tt}) => {
        $crate::__bt_codegen_tokio!(@eval $self $bb {race $l $s $ods})
    };
    (@eval async $self:ident $bb:ident {pjoin $l:tt $s:literal $od:tt}) => {
        $crate::__bt_codegen_tokio!(@eval $self $bb {pjoin $l $s $od})
    };
}
