//! Shared per-item stage evaluator (`__xform_op_eval!`) used by sync push, async push, and pull.

/// Evaluates a single stage's value expression using caller-hygienic `$self` and `$val`
/// identifiers and pre-stamped `($od, $sd)` tuple slot paths.
#[doc(hidden)]
#[macro_export]
macro_rules! __xform_op_eval {
    ($self:ident, $val:ident, $od:tt, $sd:tt, map($f:expr)) => {
        ($crate::__xform_slot!($self.0.ops, $od))($val)
    };

    ($self:ident, $val:ident, $od:tt, $sd:tt, filter($f:expr)) => {{
        let __keep = ($crate::__xform_slot!($self.0.ops, $od))(&$val);
        if __keep {
            ::core::option::Option::Some($val)
        } else {
            ::core::option::Option::None
        }
    }};

    ($self:ident, $val:ident, $od:tt, $sd:tt, filter_map($f:expr)) => {
        ($crate::__xform_slot!($self.0.ops, $od))($val)
    };

    ($self:ident, $val:ident, $od:tt, $sd:tt, inspect($f:expr)) => {{
        ($crate::__xform_slot!($self.0.ops, $od))(&$val);
        $val
    }};

    ($self:ident, $val:ident, $od:tt, $sd:tt, try_map($f:expr)) => {
        match ($crate::__xform_slot!($self.0.ops, $od))($val) {
            ::core::result::Result::Ok(__ok) => {
                ::core::result::Result::Ok(::core::option::Option::Some(__ok))
            }
            ::core::result::Result::Err(__err) => ::core::result::Result::Err(__err),
        }
    };

    ($self:ident, $val:ident, $od:tt, $sd:tt, try_filter($f:expr)) => {{
        let __res = ($crate::__xform_slot!($self.0.ops, $od))(&$val);
        match __res {
            ::core::result::Result::Ok(true) => {
                ::core::result::Result::Ok(::core::option::Option::Some($val))
            }
            ::core::result::Result::Ok(false) => {
                ::core::result::Result::Ok(::core::option::Option::None)
            }
            ::core::result::Result::Err(__err) => ::core::result::Result::Err(__err),
        }
    }};

    ($self:ident, $val:ident, $od:tt, $sd:tt, flat_map($f:expr)) => {
        ::core::iter::IntoIterator::into_iter(($crate::__xform_slot!($self.0.ops, $od))($val))
    };

    ($self:ident, $val:ident, $od:tt, $sd:tt, flatten()) => {
        ::core::iter::IntoIterator::into_iter($val)
    };

    ($self:ident, $val:ident, $od:tt, $sd:tt, skip($n:expr)) => {{
        let __rem = &mut ($crate::__xform_slot!($self.0.state, $sd));
        if *__rem > 0 {
            *__rem -= 1;
            ::core::option::Option::None
        } else {
            ::core::option::Option::Some($val)
        }
    }};

    ($self:ident, $val:ident, $od:tt, $sd:tt, skip_while($f:expr)) => {{
        let __skip = if $crate::__xform_slot!($self.0.state, $sd) {
            if ($crate::__xform_slot!($self.0.ops, $od))(&$val) {
                true
            } else {
                $crate::__xform_slot!($self.0.state, $sd) = false;
                false
            }
        } else {
            false
        };
        if __skip {
            ::core::option::Option::None
        } else {
            ::core::option::Option::Some($val)
        }
    }};

    ($self:ident, $val:ident, $od:tt, $sd:tt, enumerate()) => {{
        let __counter = &mut ($crate::__xform_slot!($self.0.state, $sd));
        let __idx = *__counter;
        *__counter += 1;
        (__idx, $val)
    }};

    ($self:ident, $val:ident, $od:tt, $sd:tt, dedup()) => {{
        let __is_dup = {
            let __last = &mut ($crate::__xform_slot!($self.0.state, $sd));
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
            ::core::option::Option::Some($val)
        }
    }};

    ($self:ident, $val:ident, $od:tt, $sd:tt, scan($init:expr, $f:expr)) => {
        ($crate::__xform_slot!($self.0.ops, $od))(
            &mut ($crate::__xform_slot!($self.0.state, $sd)),
            $val,
        )
    };

    ($self:ident, $val:ident, $od:tt, $sd:tt, reduce($init:expr, $f:expr)) => {{
        if let ::core::option::Option::Some(__acc) =
            ($crate::__xform_slot!($self.0.state, $sd)).as_mut()
        {
            ($crate::__xform_slot!($self.0.ops, $od))(__acc, $val);
        }
    }};

    ($self:ident, $val:ident, $od:tt, $sd:tt, chunk($n:expr)) => {{
        let __n: usize = $crate::__xform_slot!($self.0.ops, $od);
        match ($crate::__xform_slot!($self.0.state, $sd)).as_mut() {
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
    }};

    ($self:ident, $val:ident, $od:tt, $sd:tt, batch($n:expr)) => {{
        let __n: usize = $crate::__xform_slot!($self.0.ops, $od);
        let __buf = &mut ($crate::__xform_slot!($self.0.state, $sd));
        if __buf.is_empty() && __buf.capacity() < __n {
            __buf.reserve(__n);
        }
        __buf.push($val);
        if __buf.len() >= __n {
            ::core::option::Option::Some(::core::mem::take(__buf))
        } else {
            ::core::option::Option::None
        }
    }};

    ($self:ident, $val:ident, $od:tt, $sd:tt, chunk_timeout($n:expr, $dur:expr)) => {{
        let __n: usize = $crate::__xform_slot!($self.0.ops, $od);
        let (__opt_buf, __dur, __deadline) = &mut ($crate::__xform_slot!($self.0.state, $sd));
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
                        *__deadline =
                            ::core::option::Option::Some($crate::__private::now_instant() + *__dur);
                    }
                    ::core::option::Option::None
                }
            }
            ::core::option::Option::None => ::core::option::Option::None,
        }
    }};

    ($self:ident, $val:ident, $od:tt, $sd:tt, map_async($f:expr)) => {{
        let __fut = ($crate::__xform_slot!($self.0.ops, $od))($val);
        __fut
    }
    .await};

    ($self:ident, $val:ident, $od:tt, $sd:tt, and_then_async($f:expr)) => {
        match {
            let __fut = ($crate::__xform_slot!($self.0.ops, $od))($val);
            __fut
        }
        .await
        {
            ::core::result::Result::Ok(__ok) => {
                ::core::result::Result::Ok(::core::option::Option::Some(__ok))
            }
            ::core::result::Result::Err(__err) => ::core::result::Result::Err(__err),
        }
    };

    ($self:ident, $val:ident, $od:tt, $sd:tt, filter_map_async($f:expr)) => {{
        let __fut = ($crate::__xform_slot!($self.0.ops, $od))($val);
        __fut
    }
    .await};

    ($self:ident, $val:ident, $od:tt, $sd:tt, try_filter_map_async($f:expr)) => {{
        let __fut = ($crate::__xform_slot!($self.0.ops, $od))($val);
        __fut
    }
    .await};
}
