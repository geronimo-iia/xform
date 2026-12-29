//! Unified sync/async tree evaluator and recursive `Describe` emitter over Tree IR.

/// Evaluates Behavior Tree IR nodes inside `__Bt::__tick_sync` / `__Bt::__tick_async` and builds
/// recursive [`StageDescriptor`](crate::StageDescriptor) trees for [`Describe`](crate::Describe).
#[doc(hidden)]
#[macro_export]
macro_rules! __bt_codegen {
    // =========================================================================
    // LEAF EVALUATORS (`sync` AND `async`)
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
    // STATELESS DECORATORS (`invert`, `force_success`, `force_failure`, `guard`)
    // =========================================================================
    (@eval $exec:ident $self:ident $bb:ident {unary $l:tt $s:literal invert $od:tt $sd:tt $child:tt}) => {{
        $crate::__xform_describe!(@trace_stage $l $s);
        $crate::bt::BtStatus::invert($crate::__bt_codegen!(@eval $exec $self $bb $child))
    }};

    (@eval $exec:ident $self:ident $bb:ident {unary $l:tt $s:literal force_success $od:tt $sd:tt $child:tt}) => {{
        $crate::__xform_describe!(@trace_stage $l $s);
        match $crate::__bt_codegen!(@eval $exec $self $bb $child) {
            $crate::bt::BtStatus::Running => $crate::bt::BtStatus::Running,
            $crate::bt::BtStatus::Success | $crate::bt::BtStatus::Failure => {
                $crate::bt::BtStatus::Success
            }
        }
    }};

    (@eval $exec:ident $self:ident $bb:ident {unary $l:tt $s:literal force_failure $od:tt $sd:tt $child:tt}) => {{
        $crate::__xform_describe!(@trace_stage $l $s);
        match $crate::__bt_codegen!(@eval $exec $self $bb $child) {
            $crate::bt::BtStatus::Running => $crate::bt::BtStatus::Running,
            $crate::bt::BtStatus::Success | $crate::bt::BtStatus::Failure => {
                $crate::bt::BtStatus::Failure
            }
        }
    }};

    (@eval $exec:ident $self:ident $bb:ident {unary $l:tt $s:literal guard $od:tt $sd:tt $child:tt}) => {{
        $crate::__xform_describe!(@trace_stage $l $s);
        let __ok = ($crate::__xform_slot!($self.0.ops, $od))(&$bb);
        if __ok {
            $crate::__bt_codegen!(@eval $exec $self $bb $child)
        } else {
            $crate::bt::BtStatus::Success
        }
    }};

    // =========================================================================
    // COMPOSITES (`sequence`, `fallback`, `decision`)
    // =========================================================================
    (@eval $exec:ident $self:ident $bb:ident {list $l:tt $s:literal sequence $od:tt $sd:tt [$($child:tt)*]}) => {{
        $crate::__xform_describe!(@trace_stage $l $s);
        let mut __status = $crate::bt::BtStatus::Success;
        $(
            if ::core::matches!(__status, $crate::bt::BtStatus::Success) {
                __status = $crate::__bt_codegen!(@eval $exec $self $bb $child);
            }
        )*
        __status
    }};

    (@eval $exec:ident $self:ident $bb:ident {list $l:tt $s:literal fallback $od:tt $sd:tt [$($child:tt)*]}) => {{
        $crate::__xform_describe!(@trace_stage $l $s);
        let mut __status = $crate::bt::BtStatus::Failure;
        $(
            if ::core::matches!(__status, $crate::bt::BtStatus::Failure) {
                __status = $crate::__bt_codegen!(@eval $exec $self $bb $child);
            }
        )*
        __status
    }};

    (@eval $exec:ident $self:ident $bb:ident {list $l:tt $s:literal decision $od:tt $sd:tt [$ok_node:tt $err_node:tt]}) => {{
        $crate::__xform_describe!(@trace_stage $l $s);
        let __ok = ($crate::__xform_slot!($self.0.ops, $od))(&$bb);
        if __ok {
            $crate::__bt_codegen!(@eval $exec $self $bb $ok_node)
        } else {
            $crate::__bt_codegen!(@eval $exec $self $bb $err_node)
        }
    }};

    // =========================================================================
    // RECURSIVE `Describe` TREE BUILDER
    // =========================================================================
    (@describe $self:ident {leaf $l:tt $s:literal Composite $od:tt $sd:tt $op:ident}) => {{
        let __sub_desc = $crate::Describe::describe(&($crate::__xform_slot!($self.0.ops, $od)));
        $crate::StageDescriptor {
            operator: $crate::__private::Cow::Borrowed($s),
            label: $crate::__xform_describe!(@opt_cow_label $l),
            kind: $crate::StageKind::Composite,
            detail: ::core::option::Option::map(
                __sub_desc.name,
                $crate::__private::Cow::into_owned,
            ),
            children: __sub_desc.stages,
        }
    }};

    (@describe $self:ident {leaf $l:tt $s:literal $dk:ident $od:tt $sd:tt $op:ident}) => {
        $crate::StageDescriptor {
            operator: $crate::__private::Cow::Borrowed($s),
            label: $crate::__xform_describe!(@opt_cow_label $l),
            kind: $crate::StageKind::$dk,
            detail: ::core::option::Option::None,
            children: $crate::__private::Vec::new(),
        }
    };

    (@describe $self:ident {unary $l:tt $s:literal $op:ident $od:tt $sd:tt $child:tt}) => {{
        let mut __children = $crate::__private::Vec::with_capacity(1);
        __children.push($crate::__bt_codegen!(@describe $self $child));
        $crate::StageDescriptor {
            operator: $crate::__private::Cow::Borrowed($s),
            label: $crate::__xform_describe!(@opt_cow_label $l),
            kind: $crate::StageKind::Composite,
            detail: ::core::option::Option::None,
            children: __children,
        }
    }};

    (@describe $self:ident {list $l:tt $s:literal $op:ident $od:tt $sd:tt [$($child:tt)*]}) => {{
        let mut __children = $crate::__private::Vec::new();
        $(
            __children.push($crate::__bt_codegen!(@describe $self $child));
        )*
        $crate::StageDescriptor {
            operator: $crate::__private::Cow::Borrowed($s),
            label: $crate::__xform_describe!(@opt_cow_label $l),
            kind: $crate::StageKind::Composite,
            detail: ::core::option::Option::None,
            children: __children,
        }
    }};
}
