//! Pull-iterator (`into_iter_sync` / `__into_try_iter_sync`) codegen engine over Stage IR.

/// Generic pull-iterator emitter sharing `__xform_op!(@eval ...)` with `__xform_push!`.
#[doc(hidden)]
#[macro_export]
macro_rules! __xform_pull {
    // =========================================================================
    // `@step`: 7 GENERIC `StepKind` ARMS
    // =========================================================================
    (@step $self:ident, $val:ident, $done:ident, $cut:ident,) => {
        ::core::option::Option::Some(::core::result::Result::Ok($val))
    };

    // 1. `total` (`map`, `inspect`, `enumerate`, `scan`)
    (
        @step $self:ident, $val:ident, $done:ident, $cut:ident,
        [(meta $l:tt $s:literal $dk:ident $dt:ident) (slots $od:tt $sd:tt) (kind total $fl:ident $tm:ident) (op $op:ident $args:tt)]
        $($rest:tt)*
    ) => {{
        $crate::__xform_describe!(@trace_stage $l $s);
        let $val = $crate::__xform_op_eval!($self, $val, $od, $sd, $op $args);
        $crate::__xform_pull!(@step $self, $val, $done, $cut, $($rest)*)
    }};

    // 2. `opt` (`filter`, `filter_map`, `skip`, `skip_while`, `dedup`, `chunk`, `batch`)
    (
        @step $self:ident, $val:ident, $done:ident, $cut:ident,
        [(meta $l:tt $s:literal $dk:ident $dt:ident) (slots $od:tt $sd:tt) (kind opt $fl:ident $tm:ident) (op $op:ident $args:tt)]
        $($rest:tt)*
    ) => {{
        $crate::__xform_describe!(@trace_stage $l $s);
        if let ::core::option::Option::Some($val) =
            $crate::__xform_op_eval!($self, $val, $od, $sd, $op $args)
        {
            $crate::__xform_pull!(@step $self, $val, $done, $cut, $($rest)*)
        } else {
            ::core::option::Option::None
        }
    }};

    // 3. `try_opt` (`try_map`, `try_filter`)
    (
        @step $self:ident, $val:ident, $done:ident, $cut:ident,
        [(meta $l:tt $s:literal $dk:ident $dt:ident) (slots $od:tt $sd:tt) (kind try_opt $fl:ident $tm:ident) (op $op:ident $args:tt)]
        $($rest:tt)*
    ) => {{
        $crate::__xform_describe!(@trace_stage $l $s);
        match $crate::__xform_op_eval!($self, $val, $od, $sd, $op $args) {
            ::core::result::Result::Ok(::core::option::Option::Some($val)) => {
                $crate::__xform_pull!(@step $self, $val, $done, $cut, $($rest)*)
            }
            ::core::result::Result::Ok(::core::option::Option::None) => {
                ::core::option::Option::None
            }
            ::core::result::Result::Err(__err) => {
                $crate::__xform_describe!(@trace_error $l $s);
                $done = true;
                ::core::option::Option::Some(::core::result::Result::Err(__err))
            }
        }
    }};

    // 4. `absorb` (`reduce` / `fold`)
    (
        @step $self:ident, $val:ident, $done:ident, $cut:ident,
        [(meta $l:tt $s:literal $dk:ident $dt:ident) (slots $od:tt $sd:tt) (kind absorb $fl:ident $tm:ident) (op $op:ident $args:tt)]
        $($rest:tt)*
    ) => {{
        $crate::__xform_describe!(@trace_stage $l $s);
        $crate::__xform_op_eval!($self, $val, $od, $sd, $op $args);
        ::core::option::Option::None
    }};

    // 5. `fan_out` (`flat_map`, `flatten`)
    (
        @step $self:ident, $val:ident, $done:ident, $cut:ident,
        [(meta $l:tt $s:literal $dk:ident $dt:ident) (slots $od:tt $sd:tt) (kind fan_out $fl:ident $tm:ident) (op $op:ident $args:tt)]
        $($rest:tt)*
    ) => {{
        $crate::__xform_describe!(@trace_stage $l $s);
        let __sub_iter = $crate::__xform_op_eval!($self, $val, $od, $sd, $op $args);
        $crate::__xform_slot!($self.0.state, $sd) = ::core::option::Option::Some(__sub_iter);
        $crate::__xform_pull!(@drain_flat $self, $done, $cut, $sd, $($rest)*)
    }};

    // 6. `take`
    (
        @step $self:ident, $val:ident, $done:ident, $cut:ident,
        [(meta $l:tt $s:literal $dk:ident $dt:ident) (slots $od:tt $sd:tt) (kind take $fl:ident $tm:ident) (op $op:ident $args:tt)]
        $($rest:tt)*
    ) => {{
        $crate::__xform_describe!(@trace_stage $l $s);
        let __rem = &mut ($crate::__xform_slot!($self.0.state, $sd));
        if *__rem == 0 {
            $cut = true;
            ::core::option::Option::None
        } else {
            *__rem -= 1;
            let __exhausted = *__rem == 0;
            let __down = $crate::__xform_pull!(@step $self, $val, $done, $cut, $($rest)*);
            if __exhausted {
                $cut = true;
            }
            __down
        }
    }};

    // 7. `take_while`
    (
        @step $self:ident, $val:ident, $done:ident, $cut:ident,
        [(meta $l:tt $s:literal $dk:ident $dt:ident) (slots $od:tt $sd:tt) (kind take_while $fl:ident $tm:ident) (op $op:ident $args:tt)]
        $($rest:tt)*
    ) => {{
        $crate::__xform_describe!(@trace_stage $l $s);
        if !($crate::__xform_slot!($self.0.state, $sd)) {
            $cut = true;
            ::core::option::Option::None
        } else if !($crate::__xform_slot!($self.0.ops, $od))(&$val) {
            $crate::__xform_slot!($self.0.state, $sd) = false;
            $cut = true;
            ::core::option::Option::None
        } else {
            $crate::__xform_pull!(@step $self, $val, $done, $cut, $($rest)*)
        }
    }};

    // =========================================================================
    // `@drain_flat` & `@resume` (DEPTH-FIRST FAN-OUT RESUMPTION)
    // =========================================================================
    (@drain_flat $self:ident, $done:ident, $cut:ident, $sd:tt, $($rest:tt)*) => {{
        let mut __out = ::core::option::Option::None;
        while !$done && !$cut {
            let __next_sub = match $crate::__xform_slot!($self.0.state, $sd).as_mut() {
                ::core::option::Option::Some(__it) => ::core::iter::Iterator::next(__it),
                ::core::option::Option::None => break,
            };
            if let ::core::option::Option::Some(__sub_val) = __next_sub {
                let __step_out =
                    $crate::__xform_pull!(@step $self, __sub_val, $done, $cut, $($rest)*);
                if $cut {
                    $crate::__xform_slot!($self.0.state, $sd) = ::core::option::Option::None;
                }
                if let ::core::option::Option::Some(__res) = __step_out {
                    __out = ::core::option::Option::Some(__res);
                    break;
                }
            } else {
                $crate::__xform_slot!($self.0.state, $sd) = ::core::option::Option::None;
                break;
            }
        }
        __out
    }};

    (@resume $self:ident, $done:ident, $cut:ident,) => {
        ::core::option::Option::None
    };
    (
        @resume $self:ident, $done:ident, $cut:ident,
        [(meta $l:tt $s:literal $dk:ident $dt:ident) (slots $od:tt $sd:tt) (kind fan_out $fl:ident $tm:ident) (op $op:ident $args:tt)]
        $($rest:tt)*
    ) => {{
        let __deep = $crate::__xform_pull!(@resume $self, $done, $cut, $($rest)*);
        if $cut {
            $crate::__xform_slot!($self.0.state, $sd) = ::core::option::Option::None;
        }
        if let ::core::option::Option::Some(__res) = __deep {
            ::core::option::Option::Some(__res)
        } else if $cut {
            ::core::option::Option::None
        } else {
            $crate::__xform_pull!(@drain_flat $self, $done, $cut, $sd, $($rest)*)
        }
    }};
    (@resume $self:ident, $done:ident, $cut:ident, $_passthrough:tt $($rest:tt)*) => {
        $crate::__xform_pull!(@resume $self, $done, $cut, $($rest)*)
    };

    // =========================================================================
    // `@flush` (STEP-BY-STEP BUFFER FLUSHING FOR CASCADING PULL)
    // =========================================================================
    (@flush $self:ident, $done:ident, $cut:ident, $progressed:ident,) => {
        ::core::option::Option::None
    };
    (
        @flush $self:ident, $done:ident, $cut:ident, $progressed:ident,
        [(meta $l:tt $s:literal $dk:ident $dt:ident) (slots $od:tt $sd:tt) (kind $ek:ident flush_opt_vec $tm:ident) (op $op:ident $args:tt)]
        $($rest:tt)*
    ) => {{
        if let ::core::option::Option::Some(__buf) =
            ($crate::__xform_slot!($self.0.state, $sd)).take()
        {
            $progressed = true;
            if __buf.is_empty() {
                ::core::option::Option::None
            } else {
                $crate::__xform_pull!(@step $self, __buf, $done, $cut, $($rest)*)
            }
        } else {
            $crate::__xform_pull!(@flush $self, $done, $cut, $progressed, $($rest)*)
        }
    }};
    (
        @flush $self:ident, $done:ident, $cut:ident, $progressed:ident,
        [(meta $l:tt $s:literal $dk:ident $dt:ident) (slots $od:tt $sd:tt) (kind $ek:ident flush_opt_val $tm:ident) (op $op:ident $args:tt)]
        $($rest:tt)*
    ) => {{
        if let ::core::option::Option::Some(__acc) =
            ($crate::__xform_slot!($self.0.state, $sd)).take()
        {
            $progressed = true;
            $crate::__xform_pull!(@step $self, __acc, $done, $cut, $($rest)*)
        } else {
            $crate::__xform_pull!(@flush $self, $done, $cut, $progressed, $($rest)*)
        }
    }};
    (
        @flush $self:ident, $done:ident, $cut:ident, $progressed:ident,
        [(meta $l:tt $s:literal $dk:ident $dt:ident) (slots $od:tt $sd:tt) (kind $ek:ident flush_clear_vec $tm:ident) (op $op:ident $args:tt)]
        $($rest:tt)*
    ) => {{
        ($crate::__xform_slot!($self.0.state, $sd)).clear();
        $crate::__xform_pull!(@flush $self, $done, $cut, $progressed, $($rest)*)
    }};
    (@flush $self:ident, $done:ident, $cut:ident, $progressed:ident, $_passthrough:tt $($rest:tt)*) => {
        $crate::__xform_pull!(@flush $self, $done, $cut, $progressed, $($rest)*)
    };
}
