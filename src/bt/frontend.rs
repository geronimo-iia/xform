//! Stack-based pre-order Tree IR frontend (pool, leaves, and frame stack completion).

/// Entry point, leaf analyzer, and frame stack popper for [`bt!`](crate::bt!) and
/// [`define_btree!`](crate::define_btree). Composite and decorator dispatch lives in `nodes.rs`.
#[doc(hidden)]
#[macro_export]
macro_rules! __bt_frontend {
    // =========================================================================
    // ENTRY & 64-SLOT GENERIC PARAMETER POOL
    // =========================================================================
    (@entry $target:tt $ctx:tt $init_mode:ident $([$lbl:literal])? $op:ident $args:tt $(,)?) => {
        $crate::__bt_frontend! {
            @walk $target $ctx $init_mode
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
            []
            []
            [__Bb: ::core::marker::Send, __Err: ::core::marker::Send,]
            []
            []
            []
            []
            []
            []
            [($($lbl)?) $op $args]
        }
    };
    (@entry $target:tt $ctx:tt $init_mode:ident $($bad:tt)+) => {
        ::core::compile_error! { ::core::concat!(
            "bt!: unrecognized behavior tree syntax near `",
            ::core::stringify!($($bad)+),
            "`"
        ) }
    };

    // =========================================================================
    // LEAVES
    // =========================================================================
    (
        @walk $t:tt $c:tt $m:ident
        [($F:ident, $T:ident, $U:ident) $($pool:tt)*]
        [$($params:ident)*] [$($sb:tt)*] [$($ab:tt)*]
        [$($ops:ty),* $(,)?] [$($st:ty),* $(,)?]
        [$($od:tt)*] [$($sd:tt)*] [$($build:tt)*] [$($stack:tt)*]
        [($($l:literal)?) condition($f:expr $(,)?)]
    ) => {
        $crate::__bt_frontend! {
            @pop $t $c $m [$($pool)*]
            [$($params)* $F]
            [$($sb)* $F: ::core::ops::FnMut(&__Bb) -> bool,]
            [$($ab)* $F: ::core::ops::FnMut(&__Bb) -> bool + ::core::marker::Send,]
            [$($ops,)* $F] [$($st),*]
            [$($od)* o] [$($sd)*]
            [$($build)* (condition ($f))]
            [$($stack)*]
            {leaf ($($l)?) "condition" Stateless [$($od)*] [] condition}
        }
    };

    (
        @walk $t:tt $c:tt $m:ident
        [($F:ident, $T:ident, $U:ident) $($pool:tt)*]
        [$($params:ident)*] [$($sb:tt)*] [$($ab:tt)*]
        [$($ops:ty),* $(,)?] [$($st:ty),* $(,)?]
        [$($od:tt)*] [$($sd:tt)*] [$($build:tt)*] [$($stack:tt)*]
        [($($l:literal)?) action($f:expr $(,)?)]
    ) => {
        $crate::__bt_frontend! {
            @pop $t $c $m [$($pool)*]
            [$($params)* $F]
            [$($sb)* $F: ::core::ops::FnMut(&mut __Bb) -> $crate::bt::BtStatus,]
            [$($ab)* $F: ::core::ops::FnMut(&mut __Bb) -> $crate::bt::BtStatus + ::core::marker::Send,]
            [$($ops,)* $F] [$($st),*]
            [$($od)* o] [$($sd)*]
            [$($build)* (action ($f))]
            [$($stack)*]
            {leaf ($($l)?) "action" Stateless [$($od)*] [] action}
        }
    };

    (
        @walk $t:tt $c:tt $m:ident
        [($F:ident, $T:ident, $U:ident) $($pool:tt)*]
        [$($params:ident)*] [$($sb:tt)*] [$($ab:tt)*]
        [$($ops:ty),* $(,)?] [$($st:ty),* $(,)?]
        [$($od:tt)*] [$($sd:tt)*] [$($build:tt)*] [$($stack:tt)*]
        [($($l:literal)?) try_action($f:expr $(,)?)]
    ) => {
        $crate::__bt_frontend! {
            @pop $t $c $m [$($pool)*]
            [$($params)* $F]
            [$($sb)* $F: ::core::ops::FnMut(&mut __Bb) -> ::core::result::Result<$crate::bt::BtStatus, __Err>,]
            [$($ab)* $F: ::core::ops::FnMut(&mut __Bb) -> ::core::result::Result<$crate::bt::BtStatus, __Err> + ::core::marker::Send,]
            [$($ops,)* $F] [$($st),*]
            [$($od)* o] [$($sd)*]
            [$($build)* (try_action ($f))]
            [$($stack)*]
            {leaf ($($l)?) "try_action" Fallible [$($od)*] [] try_action}
        }
    };

    (
        @walk $t:tt $c:tt $_m:ident
        [($F:ident, $T:ident, $U:ident) $($pool:tt)*]
        [$($params:ident)*] [$($sb:tt)*] [$($ab:tt)*]
        [$($ops:ty),* $(,)?] [$($st:ty),* $(,)?]
        [$($od:tt)*] [$($sd:tt)*] [$($build:tt)*] [$($stack:tt)*]
        [($($l:literal)?) action_async($f:expr $(,)?)]
    ) => {
        $crate::__bt_frontend! {
            @pop $t $c async_only [$($pool)*]
            [$($params)* $F $T $U]
            [$($sb)*]
            [
                $($ab)*
                $F: ::core::ops::FnMut(__Bb) -> $T + ::core::marker::Send,
                $T: ::core::future::Future<Output = $U> + ::core::marker::Send,
                $U: ::core::convert::Into<$crate::bt::Tick<__Bb>> + ::core::marker::Send,
            ]
            [$($ops,)* $F] [$($st),*]
            [$($od)* o] [$($sd)*]
            [$($build)* (action_async ($f))]
            [$($stack)*]
            {leaf ($($l)?) "action_async" Async [$($od)*] [] action_async}
        }
    };

    (
        @walk $t:tt $c:tt $_m:ident
        [($F:ident, $T:ident, $U:ident) $($pool:tt)*]
        [$($params:ident)*] [$($sb:tt)*] [$($ab:tt)*]
        [$($ops:ty),* $(,)?] [$($st:ty),* $(,)?]
        [$($od:tt)*] [$($sd:tt)*] [$($build:tt)*] [$($stack:tt)*]
        [($($l:literal)?) try_action_async($f:expr $(,)?)]
    ) => {
        $crate::__bt_frontend! {
            @pop $t $c async_only [$($pool)*]
            [$($params)* $F $T $U]
            [$($sb)*]
            [
                $($ab)*
                $F: ::core::ops::FnMut(__Bb) -> $T + ::core::marker::Send,
                $T: ::core::future::Future<Output = ::core::result::Result<$U, __Err>> + ::core::marker::Send,
                $U: ::core::convert::Into<$crate::bt::Tick<__Bb>> + ::core::marker::Send,
            ]
            [$($ops,)* $F] [$($st),*]
            [$($od)* o] [$($sd)*]
            [$($build)* (try_action_async ($f))]
            [$($stack)*]
            {leaf ($($l)?) "try_action_async" Async [$($od)*] [] try_action_async}
        }
    };

    (
        @walk $t:tt $c:tt $m:ident
        [($F:ident, $T:ident, $U:ident) $($pool:tt)*]
        [$($params:ident)*] [$($sb:tt)*] [$($ab:tt)*]
        [$($ops:ty),* $(,)?] [$($st:ty),* $(,)?]
        [$($od:tt)*] [$($sd:tt)*] [$($build:tt)*] [$($stack:tt)*]
        [($($l:literal)?) sub($s:expr $(,)?)]
    ) => {
        $crate::__bt_frontend! {
            @pop $t $c $m [$($pool)*]
            [$($params)* $F]
            [$($sb)* $F: $crate::SyncTransducer<__Bb, Out = $crate::bt::Tick<__Bb>, Err = __Err> + $crate::Describe,]
            [$($ab)* $F: $crate::AsyncTransducer<__Bb, Out = $crate::bt::Tick<__Bb>, Err = __Err> + $crate::Describe,]
            [$($ops,)* $F] [$($st),*]
            [$($od)* o] [$($sd)*]
            [$($build)* (sub ($s))]
            [$($stack)*]
            {leaf ($($l)?) "sub" Composite [$($od)*] [] sub}
        }
    };

    (
        @walk $t:tt $c:tt $_m:ident
        [($F:ident, $T:ident, $U:ident) $($pool:tt)*]
        [$($params:ident)*] [$($sb:tt)*] [$($ab:tt)*]
        [$($ops:ty),* $(,)?] [$($st:ty),* $(,)?]
        [$($od:tt)*] [$($sd:tt)*] [$($build:tt)*] [$($stack:tt)*]
        [($($l:literal)?) sub_async($s:expr $(,)?)]
    ) => {
        $crate::__bt_frontend! {
            @pop $t $c async_only [$($pool)*]
            [$($params)* $F]
            [$($sb)*]
            [$($ab)* $F: $crate::AsyncTransducer<__Bb, Out = $crate::bt::Tick<__Bb>, Err = __Err> + $crate::Describe,]
            [$($ops,)* $F] [$($st),*]
            [$($od)* o] [$($sd)*]
            [$($build)* (sub_async ($s))]
            [$($stack)*]
            {leaf ($($l)?) "sub_async" Composite [$($od)*] [] sub_async}
        }
    };

    // Delegate non-leaf nodes (decorators, composites, loops, switch) to `__bt_nodes!`
    (
        @walk $t:tt $c:tt $m:ident $pool:tt
        [$($params:ident)*] [$($sb:tt)*] [$($ab:tt)*]
        [$($ops:ty),* $(,)?] [$($st:ty),* $(,)?]
        [$($od:tt)*] [$($sd:tt)*] [$($build:tt)*] [$($stack:tt)*]
        $node:tt
    ) => {
        $crate::__bt_nodes! {
            @walk $t $c $m $pool
            [$($params)*] [$($sb)*] [$($ab)*]
            [$($ops),*] [$($st),*]
            [$($od)*] [$($sd)*] [$($build)*] [$($stack)*]
            $node
        }
    };

    // =========================================================================
    // FRAME STACK POP & COMPLETION
    // =========================================================================
    (
        @pop $t:tt $c:tt $m:ident $pool:tt
        [$($params:ident)*] [$($sb:tt)*] [$($ab:tt)*]
        [$($ops:ty),* $(,)?] [$($st:ty),* $(,)?]
        [$($od:tt)*] [$($sd:tt)*] [$($build:tt)*]
        [(unary $l:tt $s:literal $op:ident $dt:ident $fod:tt $fsd:tt) $($stack:tt)*]
        $child_ir:tt
    ) => {
        $crate::__bt_frontend! {
            @pop $t $c $m $pool [$($params)*] [$($sb)*] [$($ab)*] [$($ops),*] [$($st),*]
            [$($od)*] [$($sd)*] [$($build)*] [$($stack)*]
            {unary $l $s $op $dt $fod $fsd $child_ir}
        }
    };

    (
        @pop $t:tt $c:tt $m:ident $pool:tt
        [$($params:ident)*] [$($sb:tt)*] [$($ab:tt)*]
        [$($ops:ty),* $(,)?] [$($st:ty),* $(,)?]
        [$($od:tt)*] [$($sd:tt)*] [$($build:tt)*]
        [(list $l:tt $s:literal $op:ident $dt:ident $fod:tt $fsd:tt [$($done:tt)*] [$next:tt $($rem:tt)*]) $($stack:tt)*]
        $child_ir:tt
    ) => {
        $crate::__bt_frontend! {
            @walk $t $c $m $pool [$($params)*] [$($sb)*] [$($ab)*] [$($ops),*] [$($st),*]
            [$($od)*] [$($sd)*] [$($build)*]
            [(list $l $s $op $dt $fod $fsd [$($done)* $child_ir] [$($rem)*]) $($stack)*]
            $next
        }
    };

    (
        @pop $t:tt $c:tt $m:ident $pool:tt
        [$($params:ident)*] [$($sb:tt)*] [$($ab:tt)*]
        [$($ops:ty),* $(,)?] [$($st:ty),* $(,)?]
        [$($od:tt)*] [$($sd:tt)*] [$($build:tt)*]
        [(list $l:tt $s:literal $op:ident $dt:ident $fod:tt $fsd:tt [$($done:tt)*] []) $($stack:tt)*]
        $child_ir:tt
    ) => {
        $crate::__bt_frontend! {
            @pop $t $c $m $pool [$($params)*] [$($sb)*] [$($ab)*] [$($ops),*] [$($st),*]
            [$($od)*] [$($sd)*] [$($build)*] [$($stack)*]
            {list $l $s $op $dt $fod $fsd [$($done)* $child_ir]}
        }
    };

    // Switch frame progression: arm -> next arm -> default -> completed `{switch ...}`
    (
        @pop $t:tt $c:tt $m:ident $pool:tt
        [$($params:ident)*] [$($sb:tt)*] [$($ab:tt)*]
        [$($ops:ty),* $(,)?] [$($st:ty),* $(,)?]
        [$($od:tt)*] [$($sd:tt)*] [$($build:tt)*]
        [(switch $l:tt $s:literal $fod:tt [$($done:tt)*] [$next_node:tt $($rem:tt)*] $def_node:tt) $($stack:tt)*]
        $child_ir:tt
    ) => {
        $crate::__bt_frontend! {
            @walk $t $c $m $pool [$($params)*] [$($sb)*] [$($ab)*] [$($ops),*] [$($st),*]
            [$($od)*] [$($sd)*] [$($build)*]
            [(switch $l $s $fod [$($done)* $child_ir] [$($rem)*] $def_node) $($stack)*]
            $next_node
        }
    };

    (
        @pop $t:tt $c:tt $m:ident $pool:tt
        [$($params:ident)*] [$($sb:tt)*] [$($ab:tt)*]
        [$($ops:ty),* $(,)?] [$($st:ty),* $(,)?]
        [$($od:tt)*] [$($sd:tt)*] [$($build:tt)*]
        [(switch $l:tt $s:literal $fod:tt [$($done:tt)*] [] $def_node:tt) $($stack:tt)*]
        $child_ir:tt
    ) => {
        $crate::__bt_frontend! {
            @walk $t $c $m $pool [$($params)*] [$($sb)*] [$($ab)*] [$($ops),*] [$($st),*]
            [$($od)*] [$($sd)*] [$($build)*]
            [(switch_def $l $s $fod [$($done)* $child_ir]) $($stack)*]
            $def_node
        }
    };

    (
        @pop $t:tt $c:tt $m:ident $pool:tt
        [$($params:ident)*] [$($sb:tt)*] [$($ab:tt)*]
        [$($ops:ty),* $(,)?] [$($st:ty),* $(,)?]
        [$($od:tt)*] [$($sd:tt)*] [$($build:tt)*]
        [(switch_def $l:tt $s:literal $fod:tt [$($done:tt)*]) $($stack:tt)*]
        $def_ir:tt
    ) => {
        $crate::__bt_frontend! {
            @pop $t $c $m $pool [$($params)*] [$($sb)*] [$($ab)*] [$($ops),*] [$($st),*]
            [$($od)*] [$($sd)*] [$($build)*] [$($stack)*]
            {switch $l $s $fod [$($done)*] $def_ir}
        }
    };

    // Completed root Tree IR: route to expression emitter or `define_btree!` item emitter
    (
        @pop bt_expr (($bb_ty:ty), ($err_ty:ty)) $m:ident $pool:tt
        [$($params:ident)*] [$($sb:tt)*] [$($ab:tt)*]
        [$($ops:ty),* $(,)?] [$($st:ty),* $(,)?]
        [$($od:tt)*] [$($sd:tt)*] [$($build:tt)*]
        []
        $root_ir:tt
    ) => {
        $crate::__bt_internal! {
            @emit $m ($bb_ty) ($err_ty)
            [$($params)*] [$($sb)*] [$($ab)*]
            [$($ops),*] [$($st),*]
            [$($build)*]
            $root_ir
        }
    };

    (
        @pop (define_fn [$($meta:tt)*] ($vis:vis) $name:ident ($($args:tt)*) ($bb_ty:ty) ($err_ty:ty) { $($body:tt)* })
        $_c:tt $m:ident $pool:tt
        [$($params:ident)*] [$($sb:tt)*] [$($ab:tt)*]
        [$($ops:ty),* $(,)?] [$($st:ty),* $(,)?]
        [$($od:tt)*] [$($sd:tt)*] [$($build:tt)*]
        []
        $root_ir:tt
    ) => {
        $crate::__bt_define! {
            @fn_emit $m [$($meta)*] ($vis) $name ($($args)*) ($bb_ty) ($err_ty) { $($body)* }
        }
    };

    (
        @pop (define_struct [$($meta:tt)*] ($vis:vis) $name:ident ($($args:tt)*) ($bb_ty:ty) ($err_ty:ty) { $($body:tt)* })
        $_c:tt $m:ident $pool:tt
        [$($params:ident)*] [$($sb:tt)*] [$($ab:tt)*]
        [$($ops:ty),* $(,)?] [$($st:ty),* $(,)?]
        [$($od:tt)*] [$($sd:tt)*] [$($build:tt)*]
        []
        $root_ir:tt
    ) => {
        $crate::__bt_define! {
            @struct_emit $m [$($meta)*] ($vis) $name ($($args)*) ($bb_ty) ($err_ty) { $($body)* }
        }
    };
}
