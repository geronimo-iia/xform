//! `Describe` implementation emitter and tracing hooks for fused pipelines.

/// Internal `Describe` and tracing helpers for [`xform!`](crate::xform).
#[doc(hidden)]
#[macro_export]
macro_rules! __xform_describe {
    (@opt_label ()) => { ::core::option::Option::None };
    (@opt_label ($l:literal)) => { ::core::option::Option::Some($l) };

    (@opt_cow_label ()) => { ::core::option::Option::None };
    (@opt_cow_label ($l:literal)) => {
        ::core::option::Option::Some($crate::__private::Cow::Borrowed($l))
    };

    (@trace_stage () $op:literal) => {};
    (@trace_stage ($l:literal) $op:literal) => {
        $crate::__private::trace_stage_enter(::core::option::Option::Some($l), $op);
    };

    (@trace_error () $op:literal) => {
        $crate::__private::trace_stage_error(::core::option::Option::None, $op);
    };
    (@trace_error ($l:literal) $op:literal) => {
        $crate::__private::trace_stage_error(::core::option::Option::Some($l), $op);
    };

    (@detail $self:ident, $od:tt, $sd:tt, none) => {
        ::core::option::Option::None
    };
    (@detail $self:ident, $od:tt, $sd:tt, state_n) => {
        ::core::option::Option::Some($crate::__private::format!(
            "n = {}",
            $crate::__xform_slot!($self.0.state, $sd)
        ))
    };
    (@detail $self:ident, $od:tt, $sd:tt, ops_n) => {
        ::core::option::Option::Some($crate::__private::format!(
            "n = {}",
            $crate::__xform_slot!($self.0.ops, $od)
        ))
    };
    (@detail $self:ident, $od:tt, $sd:tt, timeout) => {
        ::core::option::Option::Some($crate::__private::format!(
            "n = {}, timeout = {:?}",
            $crate::__xform_slot!($self.0.ops, $od),
            ($crate::__xform_slot!($self.0.state, $sd)).1
        ))
    };

    // Zero-recursion `$()*` stage descriptor builder over pre-stamped Stage IR nodes.
    (
        @emit_stages $self:ident, $out:ident,
        $(
            [(meta $l:tt $s:literal $dk:ident $dt:ident) (slots $od:tt $sd:tt) (kind $ek:ident $fl:ident $tm:ident) (op $op:ident $args:tt)]
        )*
    ) => {
        $(
            $out.push($crate::StageDescriptor {
                operator: $crate::__private::Cow::Borrowed($s),
                label: $crate::__xform_describe!(@opt_cow_label $l),
                kind: $crate::StageKind::$dk,
                detail: $crate::__xform_describe!(@detail $self, $od, $sd, $dt),
                children: $crate::__private::Vec::new(),
            });
        )*
    };

    // `Describe` trait implementation shell for `__Xform`.
    (
        @emit_impl ($xform_ty:ident) ($is_async:expr) ($out_ty:ty) [$($params:ident)*] [$($bounds:tt)*]
        [$($ops_acc:ty),*] [$($st_acc:ty),*] [$($ir:tt)*]
    ) => {
        #[allow(clippy::all, clippy::pedantic, unused_mut)]
        impl<__In, __Err $(, $params)*> $crate::Describe
            for $xform_ty<
                __In,
                __Err,
                $crate::__xform_nested_ty!($($ops_acc),*),
                $crate::__xform_nested_ty!($($st_acc),*),
            >
        where
            $($bounds)*
        {
            fn describe(&self) -> $crate::PipelineDescriptor {
                let mut __stages = $crate::__private::Vec::new();
                $crate::__xform_describe!(@emit_stages self, __stages, $($ir)*);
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
}
