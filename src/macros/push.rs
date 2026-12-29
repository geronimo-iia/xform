//! Unified push, flush, and timeout codegen engine for both `SyncTransducer` and `AsyncTransducer`.

/// Generic push/flush/timer emitter operating over pre-stamped Stage IR nodes.
///
/// Sync and async pipelines share all 7 `StepKind` arms and all 4 `FlushKind` arms; only the
/// terminal sink dispatch (`sync_sink` vs. `closure_sink` vs. `trait_sink`) differs.
#[doc(hidden)]
#[macro_export]
macro_rules! __xform_push {
    // =========================================================================
    // TERMINAL SINK DISPATCH
    // =========================================================================
    (@step $self:ident, $val:ident, $lbl:lifetime, $flow:ident, (sync_sink $sink:ident),) => {
        if let ::core::ops::ControlFlow::Break(()) = ($sink)($val)? {
            $flow = $crate::StepFlow::SinkClosed;
            break $lbl;
        }
    };
    (@step $self:ident, $val:ident, $lbl:lifetime, $flow:ident, (closure_sink $sink:ident),) => {
        let __sink_flow = {
            let __fut = ($sink)($val);
            __fut
        }
        .await?;
        if let ::core::ops::ControlFlow::Break(()) = __sink_flow {
            $flow = $crate::StepFlow::SinkClosed;
            break $lbl;
        }
    };
    (@step $self:ident, $val:ident, $lbl:lifetime, $flow:ident, (trait_sink $sink:ident),) => {
        let __sink_flow = $crate::__private::AsyncSink::emit($sink, $val).await?;
        if let ::core::ops::ControlFlow::Break(()) = __sink_flow {
            $flow = $crate::StepFlow::SinkClosed;
            break $lbl;
        }
    };

    // =========================================================================
    // 7 GENERIC `StepKind` ARMS (SYNC & ASYNC)
    // =========================================================================

    // 1. `total`: 1-to-1 infallible transform (`map`, `inspect`, `enumerate`, `scan`, `map_async`)
    (
        @step $self:ident, $val:ident, $lbl:lifetime, $flow:ident, $sink:tt,
        [(meta $l:tt $s:literal $dk:ident $dt:ident) (slots $od:tt $sd:tt) (kind total $fl:ident $tm:ident) (op $op:ident $args:tt)]
        $($rest:tt)*
    ) => {
        $crate::__xform_describe!(@trace_stage $l $s);
        let $val = $crate::__xform_op_eval!($self, $val, $od, $sd, $op $args);
        $crate::__xform_push!(@step $self, $val, $lbl, $flow, $sink, $($rest)*);
    };

    // 2. `opt`: 1-to-0..1 infallible transform (`filter`, `filter_map`, `skip`, `skip_while`,
    //    `dedup`, `chunk`, `batch`, `chunk_timeout`, `filter_map_async`)
    (
        @step $self:ident, $val:ident, $lbl:lifetime, $flow:ident, $sink:tt,
        [(meta $l:tt $s:literal $dk:ident $dt:ident) (slots $od:tt $sd:tt) (kind opt $fl:ident $tm:ident) (op $op:ident $args:tt)]
        $($rest:tt)*
    ) => {
        $crate::__xform_describe!(@trace_stage $l $s);
        let __opt = $crate::__xform_op_eval!($self, $val, $od, $sd, $op $args);
        let ::core::option::Option::Some($val) = __opt else {
            break $lbl;
        };
        $crate::__xform_push!(@step $self, $val, $lbl, $flow, $sink, $($rest)*);
    };

    // 3. `try_opt`: 1-to-0..1 fallible transform (`try_map`, `try_filter`, `and_then_async`,
    //    `try_filter_map_async`)
    (
        @step $self:ident, $val:ident, $lbl:lifetime, $flow:ident, $sink:tt,
        [(meta $l:tt $s:literal $dk:ident $dt:ident) (slots $od:tt $sd:tt) (kind try_opt $fl:ident $tm:ident) (op $op:ident $args:tt)]
        $($rest:tt)*
    ) => {
        $crate::__xform_describe!(@trace_stage $l $s);
        let __opt = match $crate::__xform_op_eval!($self, $val, $od, $sd, $op $args) {
            ::core::result::Result::Ok(__ok) => __ok,
            ::core::result::Result::Err(__err) => {
                $crate::__xform_describe!(@trace_error $l $s);
                return ::core::result::Result::Err(__err);
            }
        };
        let ::core::option::Option::Some($val) = __opt else {
            break $lbl;
        };
        $crate::__xform_push!(@step $self, $val, $lbl, $flow, $sink, $($rest)*);
    };

    // 4. `absorb`: accumulates without emitting on step (`reduce` / `fold`)
    (
        @step $self:ident, $val:ident, $lbl:lifetime, $flow:ident, $sink:tt,
        [(meta $l:tt $s:literal $dk:ident $dt:ident) (slots $od:tt $sd:tt) (kind absorb $fl:ident $tm:ident) (op $op:ident $args:tt)]
        $($rest:tt)*
    ) => {
        $crate::__xform_describe!(@trace_stage $l $s);
        $crate::__xform_op_eval!($self, $val, $od, $sd, $op $args);
        break $lbl;
    };

    // 5. `fan_out`: 1-to-Many iterator expansion (`flat_map`, `flatten`)
    (
        @step $self:ident, $val:ident, $lbl:lifetime, $flow:ident, $sink:tt,
        [(meta $l:tt $s:literal $dk:ident $dt:ident) (slots $od:tt $sd:tt) (kind fan_out $fl:ident $tm:ident) (op $op:ident $args:tt)]
        $($rest:tt)*
    ) => {
        $crate::__xform_describe!(@trace_stage $l $s);
        let __iter = $crate::__xform_op_eval!($self, $val, $od, $sd, $op $args);
        for __sub in __iter {
            '__sub_item: {
                let $val = __sub;
                $crate::__xform_push!(@step $self, $val, '__sub_item, $flow, $sink, $($rest)*);
            }
            if !::core::matches!($flow, $crate::StepFlow::Continue) {
                break $lbl;
            }
        }
    };

    // 6. `take`: emits up to N items and signals `SourceDone` immediately after the Nth
    (
        @step $self:ident, $val:ident, $lbl:lifetime, $flow:ident, $sink:tt,
        [(meta $l:tt $s:literal $dk:ident $dt:ident) (slots $od:tt $sd:tt) (kind take $fl:ident $tm:ident) (op $op:ident $args:tt)]
        $($rest:tt)*
    ) => {
        $crate::__xform_describe!(@trace_stage $l $s);
        let __exhausted = {
            let __rem = &mut ($crate::__xform_slot!($self.0.state, $sd));
            if *__rem == 0 {
                $flow = $crate::StepFlow::SourceDone;
                break $lbl;
            }
            *__rem -= 1;
            *__rem == 0
        };
        '__take_sub: {
            $crate::__xform_push!(@step $self, $val, '__take_sub, $flow, $sink, $($rest)*);
        }
        if ::core::matches!($flow, $crate::StepFlow::Continue) && __exhausted {
            $flow = $crate::StepFlow::SourceDone;
        }
        if !::core::matches!($flow, $crate::StepFlow::Continue) {
            break $lbl;
        }
    };

    // 7. `take_while`: signals `SourceDone` before emitting once predicate returns false
    (
        @step $self:ident, $val:ident, $lbl:lifetime, $flow:ident, $sink:tt,
        [(meta $l:tt $s:literal $dk:ident $dt:ident) (slots $od:tt $sd:tt) (kind take_while $fl:ident $tm:ident) (op $op:ident $args:tt)]
        $($rest:tt)*
    ) => {
        $crate::__xform_describe!(@trace_stage $l $s);
        {
            if !($crate::__xform_slot!($self.0.state, $sd)) {
                $flow = $crate::StepFlow::SourceDone;
                break $lbl;
            }
            let __keep = ($crate::__xform_slot!($self.0.ops, $od))(&$val);
            if !__keep {
                $crate::__xform_slot!($self.0.state, $sd) = false;
                $flow = $crate::StepFlow::SourceDone;
                break $lbl;
            }
        }
        $crate::__xform_push!(@step $self, $val, $lbl, $flow, $sink, $($rest)*);
    };

    // =========================================================================
    // UNIFIED FLUSH CASCADE (SYNC & ASYNC)
    // =========================================================================
    (@flush $self:ident, $sink:tt,) => {};

    (
        @flush $self:ident, $sink:tt,
        [(meta $l:tt $s:literal $dk:ident $dt:ident) (slots $od:tt $sd:tt) (kind $ek:ident flush_opt_vec $tm:ident) (op $op:ident $args:tt)]
        $($rest:tt)*
    ) => {
        let __taken_buf = ($crate::__xform_slot!($self.0.state, $sd)).take();
        if let ::core::option::Option::Some(__buf) = __taken_buf {
            if !__buf.is_empty() {
                let mut __stage_flow = $crate::StepFlow::Continue;
                '__flush_item: {
                    let __fval = __buf;
                    $crate::__xform_push!(@step $self, __fval, '__flush_item, __stage_flow, $sink, $($rest)*);
                }
                if ::core::matches!(__stage_flow, $crate::StepFlow::SinkClosed) {
                    return ::core::result::Result::Ok($crate::StepFlow::SinkClosed);
                }
            }
        }
        $crate::__xform_push!(@flush $self, $sink, $($rest)*);
    };

    (
        @flush $self:ident, $sink:tt,
        [(meta $l:tt $s:literal $dk:ident $dt:ident) (slots $od:tt $sd:tt) (kind $ek:ident flush_timeout_vec $tm:ident) (op $op:ident $args:tt)]
        $($rest:tt)*
    ) => {
        let __taken_buf = {
            let (__opt_buf, _dur, __deadline) = &mut ($crate::__xform_slot!($self.0.state, $sd));
            *__deadline = ::core::option::Option::None;
            __opt_buf.take()
        };
        if let ::core::option::Option::Some(__buf) = __taken_buf {
            if !__buf.is_empty() {
                let mut __stage_flow = $crate::StepFlow::Continue;
                '__flush_item: {
                    let __fval = __buf;
                    $crate::__xform_push!(@step $self, __fval, '__flush_item, __stage_flow, $sink, $($rest)*);
                }
                if ::core::matches!(__stage_flow, $crate::StepFlow::SinkClosed) {
                    return ::core::result::Result::Ok($crate::StepFlow::SinkClosed);
                }
            }
        }
        $crate::__xform_push!(@flush $self, $sink, $($rest)*);
    };

    (
        @flush $self:ident, $sink:tt,
        [(meta $l:tt $s:literal $dk:ident $dt:ident) (slots $od:tt $sd:tt) (kind $ek:ident flush_opt_val $tm:ident) (op $op:ident $args:tt)]
        $($rest:tt)*
    ) => {
        let __taken_acc = ($crate::__xform_slot!($self.0.state, $sd)).take();
        if let ::core::option::Option::Some(__acc) = __taken_acc {
            let mut __stage_flow = $crate::StepFlow::Continue;
            '__flush_item: {
                let __fval = __acc;
                $crate::__xform_push!(@step $self, __fval, '__flush_item, __stage_flow, $sink, $($rest)*);
            }
            if ::core::matches!(__stage_flow, $crate::StepFlow::SinkClosed) {
                return ::core::result::Result::Ok($crate::StepFlow::SinkClosed);
            }
        }
        $crate::__xform_push!(@flush $self, $sink, $($rest)*);
    };

    (
        @flush $self:ident, $sink:tt,
        [(meta $l:tt $s:literal $dk:ident $dt:ident) (slots $od:tt $sd:tt) (kind $ek:ident flush_clear_vec $tm:ident) (op $op:ident $args:tt)]
        $($rest:tt)*
    ) => {
        ($crate::__xform_slot!($self.0.state, $sd)).clear();
        $crate::__xform_push!(@flush $self, $sink, $($rest)*);
    };

    // Pass-through wildcard for all non-flushing operators
    (@flush $self:ident, $sink:tt, $_passthrough:tt $($rest:tt)*) => {
        $crate::__xform_push!(@flush $self, $sink, $($rest)*);
    };

    // =========================================================================
    // TIMEOUT DEADLINE & POLLING (`chunk_timeout`, `feature = "std"`)
    // =========================================================================

    // Zero-recursion `$()*` minimum deadline scan over Stage IR nodes
    (
        @next_deadline $self:ident, $min:ident,
        $(
            [(meta $l:tt $s:literal $dk:ident $dt:ident) (slots $od:tt $sd:tt) (kind $ek:ident $fl:ident $tm:ident) (op $op:ident $args:tt)]
        )*
    ) => {
        $(
            $crate::__xform_push!(@deadline_one $self, $min, $sd, $tm);
        )*
    };
    (@deadline_one $self:ident, $min:ident, $sd:tt, deadline) => {
        if let ::core::option::Option::Some(__dl) =
            ($crate::__xform_slot!($self.0.state, $sd)).2
        {
            $min = match $min {
                ::core::option::Option::Some(__cur) if __cur <= __dl => {
                    ::core::option::Option::Some(__cur)
                }
                _ => ::core::option::Option::Some(__dl),
            };
        }
    };
    (@deadline_one $self:ident, $min:ident, $sd:tt, no_timer) => {};

    // Upstream-to-downstream expired `chunk_timeout` flush
    (@poll_timeout $self:ident, $now:ident, $sink:tt,) => {};
    (
        @poll_timeout $self:ident, $now:ident, $sink:tt,
        [(meta $l:tt $s:literal $dk:ident $dt:ident) (slots $od:tt $sd:tt) (kind $ek:ident $fl:ident deadline) (op $op:ident $args:tt)]
        $($rest:tt)*
    ) => {
        let __expired_buf = {
            let (__opt_buf, _dur, __deadline) = &mut ($crate::__xform_slot!($self.0.state, $sd));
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
                $crate::__xform_push!(@step $self, __tval, '__timeout_item, __stage_flow, $sink, $($rest)*);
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
        $crate::__xform_push!(@poll_timeout $self, $now, $sink, $($rest)*);
    };
    (@poll_timeout $self:ident, $now:ident, $sink:tt, $_passthrough:tt $($rest:tt)*) => {
        $crate::__xform_push!(@poll_timeout $self, $now, $sink, $($rest)*);
    };
}
