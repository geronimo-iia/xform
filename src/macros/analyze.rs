//! Stage IR analysis pass: 64-stage generic parameter pool and pre-stamped slot assignment.

/// Generic single-pass analyzer that threads `$cur_ty`, accumulates sync/async trait bounds,
/// and stamps every segment stage into a self-contained Stage IR node.
#[doc(hidden)]
#[macro_export]
macro_rules! __xform_analyze {
    (@entry $mode:ident $in_spec:tt [$($stages:tt)*]) => {
        $crate::__xform_analyze! {
            @step
            $mode
            $in_spec
            (__In)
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
            [] // used generic params
            [] // sync where bounds
            [__In: ::core::marker::Send, __Err: ::core::marker::Send,] // async where bounds
            [] // ops_ty list
            [] // state_ty list
            [] // current ops slot depth
            [] // current state slot depth
            [] // accumulated Stage IR nodes
            [$($stages)*]
        }
    };

    // Dispatch next stage to `__xform_op!(@meta ...)`
    (
        @step $mode:ident $in_spec:tt ($cur_ty:ty) [$($pool:tt)*]
        [$($params:ident)*] [$($sbounds:tt)*] [$($abounds:tt)*]
        [$($ops_acc:ty),* $(,)?] [$($st_acc:ty),* $(,)?]
        [$($od:tt)*] [$($sd:tt)*]
        [$($ir_acc:tt)*]
        [[($($l:literal)?) $s:literal $op:ident $args:tt] $($rest:tt)*]
    ) => {
        $crate::__xform_op_meta! {
            $op $args ($cur_ty) [$($pool)*]
            -> (__xform_analyze @cont
                $mode $in_spec (($($l)?) $s $op $args)
                [$($params)*] [$($sbounds)*] [$($abounds)*]
                [$($ops_acc),*] [$($st_acc),*]
                [$($od)*] [$($sd)*]
                [$($ir_acc)*]
                [$($rest)*]
            )
        }
    };

    // Receive operator metadata, stamp the Stage IR node, and advance slot paths
    (
        @cont $mode:ident $in_spec:tt ($l:tt $s:literal $op:ident $args:tt)
        [$($params:ident)*] [$($sbounds:tt)*] [$($abounds:tt)*]
        [$($ops_acc:ty),* $(,)?] [$($st_acc:ty),* $(,)?]
        [$($od:tt)*] [$($sd:tt)*]
        [$($ir_acc:tt)*]
        [$($rest:tt)*]
        (next_ty: $next_ty:ty)
        (pool: $next_pool:tt)
        (params: [$($new_p:ident)*])
        (sbounds: [$($new_sb:tt)*])
        (abounds: [$($new_ab:tt)*])
        (ops_slot: [$($new_op_ty:ty)?] [$($od_inc:tt)*])
        (st_slot: [$($new_st_ty:ty)?] [$($sd_inc:tt)*])
        (ir_kind: ($ek:ident $fl:ident $tm:ident $dk:ident $dt:ident))
    ) => {
        $crate::__xform_analyze! {
            @step $mode $in_spec ($next_ty) $next_pool
            [$($params)* $($new_p)*]
            [$($sbounds)* $($new_sb)*]
            [$($abounds)* $($new_ab)*]
            [$($ops_acc,)* $($new_op_ty)?]
            [$($st_acc,)* $($new_st_ty)?]
            [$($od)* $($od_inc)*]
            [$($sd)* $($sd_inc)*]
            [
                $($ir_acc)*
                [(meta $l $s $dk $dt) (slots [$($od)*] [$($sd)*]) (kind $ek $fl $tm) (op $op $args)]
            ]
            [$($rest)*]
        }
    };

    // Terminal case: delegate `__Xform` struct, trait impls, and builder construction back to `__xform_internal!`
    (
        @step $mode:ident $in_spec:tt ($out_ty:ty) [$($pool:tt)*]
        [$($params:ident)*] [$($sbounds:tt)*] [$($abounds:tt)*]
        [$($ops_acc:ty),* $(,)?] [$($st_acc:ty),* $(,)?]
        [$($od:tt)*] [$($sd:tt)*]
        [$($ir:tt)*]
        []
    ) => {
        $crate::__xform_internal! {
            @emit_segment $mode $in_spec ($out_ty)
            [$($params)*] [$($sbounds)*] [$($abounds)*]
            [$($ops_acc),*] [$($st_acc),*]
            [$($ir)*]
        }
    };
}
