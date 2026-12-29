//! Recursive `Describe` tree builder and parameter detail formatting for [`bt!`](crate::bt!).

/// Emits recursive [`StageDescriptor`](crate::StageDescriptor) trees from Behavior Tree IR nodes.
#[doc(hidden)]
#[macro_export]
macro_rules! __bt_describe {
    // =========================================================================
    // RUNTIME PARAMETER DETAIL FORMATTERS
    // =========================================================================
    (@detail $self:ident, $od:tt, $sd:tt, none) => {
        ::core::option::Option::None
    };
    (@detail $self:ident, $od:tt, $sd:tt, ops_k) => {
        ::core::option::Option::Some($crate::__private::format!(
            "k = {}",
            $crate::__xform_slot!($self.0.ops, $od)
        ))
    };
    (@detail $self:ident, $od:tt, $sd:tt, ops_n) => {
        ::core::option::Option::Some($crate::__private::format!(
            "n = {}",
            $crate::__xform_slot!($self.0.ops, $od)
        ))
    };
    (@detail $self:ident, $od:tt, $sd:tt, cooldown) => {
        ::core::option::Option::Some($crate::__private::format!(
            "cooldown = {:?}",
            ($crate::__xform_slot!($self.0.state, $sd)).0
        ))
    };
    (@detail $self:ident, $od:tt, $sd:tt, ops_delay) => {
        ::core::option::Option::Some($crate::__private::format!(
            "delay = {:?}",
            $crate::__xform_slot!($self.0.ops, $od)
        ))
    };
    (@detail $self:ident, $od:tt, $sd:tt, ops_timeout) => {
        ::core::option::Option::Some($crate::__private::format!(
            "timeout = {:?}",
            $crate::__xform_slot!($self.0.ops, $od)
        ))
    };

    // =========================================================================
    // RECURSIVE NODE DESCRIPTORS
    // =========================================================================
    (@node $self:ident {leaf $l:tt $s:literal Composite $od:tt $sd:tt $op:ident}) => {{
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

    (@node $self:ident {leaf $l:tt $s:literal $dk:ident $od:tt $sd:tt $op:ident}) => {
        $crate::StageDescriptor {
            operator: $crate::__private::Cow::Borrowed($s),
            label: $crate::__xform_describe!(@opt_cow_label $l),
            kind: $crate::StageKind::$dk,
            detail: ::core::option::Option::None,
            children: $crate::__private::Vec::new(),
        }
    };

    (@node $self:ident {unary $l:tt $s:literal $op:ident $dt:ident $od:tt $sd:tt $child:tt}) => {{
        let mut __children = $crate::__private::Vec::with_capacity(1);
        __children.push($crate::__bt_describe!(@node $self $child));
        $crate::StageDescriptor {
            operator: $crate::__private::Cow::Borrowed($s),
            label: $crate::__xform_describe!(@opt_cow_label $l),
            kind: $crate::StageKind::Composite,
            detail: $crate::__bt_describe!(@detail $self, $od, $sd, $dt),
            children: __children,
        }
    }};

    (@node $self:ident {list $l:tt $s:literal $op:ident $dt:ident $od:tt $sd:tt [$($child:tt)*]}) => {{
        let mut __children = $crate::__private::Vec::new();
        $(
            __children.push($crate::__bt_describe!(@node $self $child));
        )*
        $crate::StageDescriptor {
            operator: $crate::__private::Cow::Borrowed($s),
            label: $crate::__xform_describe!(@opt_cow_label $l),
            kind: $crate::StageKind::Composite,
            detail: $crate::__bt_describe!(@detail $self, $od, $sd, $dt),
            children: __children,
        }
    }};

    (@node $self:ident {switch $l:tt $s:literal $od:tt [$($arm:tt)*] $def:tt}) => {{
        let mut __children = $crate::__private::Vec::new();
        $(
            __children.push($crate::__bt_describe!(@node $self $arm));
        )*
        __children.push($crate::__bt_describe!(@node $self $def));
        $crate::StageDescriptor {
            operator: $crate::__private::Cow::Borrowed($s),
            label: $crate::__xform_describe!(@opt_cow_label $l),
            kind: $crate::StageKind::Composite,
            detail: ::core::option::Option::None,
            children: __children,
        }
    }};

    (@node $self:ident {race $l:tt $s:literal [$($od:tt)*]}) => {{
        let mut __children = $crate::__private::Vec::new();
        $(
            ::core::iter::Extend::extend(
                &mut __children,
                $crate::Describe::describe(&($crate::__xform_slot!($self.0.ops, $od))).stages,
            );
        )*
        $crate::StageDescriptor {
            operator: $crate::__private::Cow::Borrowed($s),
            label: $crate::__xform_describe!(@opt_cow_label $l),
            kind: $crate::StageKind::Composite,
            detail: ::core::option::Option::None,
            children: __children,
        }
    }};

    (@node $self:ident {pjoin $l:tt $s:literal $od:tt}) => {{
        let __pj = &($crate::__xform_slot!($self.0.ops, $od));
        $crate::StageDescriptor {
            operator: $crate::__private::Cow::Borrowed($s),
            label: $crate::__xform_describe!(@opt_cow_label $l),
            kind: $crate::StageKind::Composite,
            detail: ::core::option::Option::Some($crate::__private::format!(
                "k = {}",
                $crate::bt::BtParallelJoinDispatch::threshold(__pj)
            )),
            children: $crate::bt::BtParallelJoinDispatch::describe_children(__pj),
        }
    }};
}
