//! Single-source operator metadata (`@meta`) for all 23 canonical segment operators.

/// Declares type threading, generic pool usage, sync/async trait bounds, tuple slot allocations,
/// and orthogonal Stage IR tags `(StepKind, FlushKind, TimerKind, DescribeKind, DetailKind)` for
/// every canonical segment operator.
#[doc(hidden)]
#[macro_export]
macro_rules! __xform_op_meta {
    // --- Stateless ---
    (map($f:expr) ($cur_ty:ty) [($F:ident, $T:ident, $U:ident) $($pool:tt)*]
        -> ($cb:ident $($ctx:tt)*)
    ) => {
        $crate::$cb! {
            $($ctx)*
            (next_ty: $T)
            (pool: [$($pool)*])
            (params: [$F $T])
            (sbounds: [$F: ::core::ops::FnMut($cur_ty) -> $T,])
            (abounds: [$F: ::core::ops::FnMut($cur_ty) -> $T + ::core::marker::Send, $T: ::core::marker::Send,])
            (ops_slot: [$F] [o])
            (st_slot: [] [])
            (ir_kind: (total no_flush no_timer Stateless none))
        }
    };

    (filter($f:expr) ($cur_ty:ty) [($F:ident, $T:ident, $U:ident) $($pool:tt)*]
        -> ($cb:ident $($ctx:tt)*)
    ) => {
        $crate::$cb! {
            $($ctx)*
            (next_ty: $cur_ty)
            (pool: [$($pool)*])
            (params: [$F])
            (sbounds: [$F: ::core::ops::FnMut(&$cur_ty) -> bool,])
            (abounds: [$F: ::core::ops::FnMut(&$cur_ty) -> bool + ::core::marker::Send,])
            (ops_slot: [$F] [o])
            (st_slot: [] [])
            (ir_kind: (opt no_flush no_timer Stateless none))
        }
    };

    (filter_map($f:expr) ($cur_ty:ty) [($F:ident, $T:ident, $U:ident) $($pool:tt)*]
        -> ($cb:ident $($ctx:tt)*)
    ) => {
        $crate::$cb! {
            $($ctx)*
            (next_ty: $T)
            (pool: [$($pool)*])
            (params: [$F $T])
            (sbounds: [$F: ::core::ops::FnMut($cur_ty) -> ::core::option::Option<$T>,])
            (abounds: [$F: ::core::ops::FnMut($cur_ty) -> ::core::option::Option<$T> + ::core::marker::Send, $T: ::core::marker::Send,])
            (ops_slot: [$F] [o])
            (st_slot: [] [])
            (ir_kind: (opt no_flush no_timer Stateless none))
        }
    };

    (inspect($f:expr) ($cur_ty:ty) [($F:ident, $T:ident, $U:ident) $($pool:tt)*]
        -> ($cb:ident $($ctx:tt)*)
    ) => {
        $crate::$cb! {
            $($ctx)*
            (next_ty: $cur_ty)
            (pool: [$($pool)*])
            (params: [$F])
            (sbounds: [$F: ::core::ops::FnMut(&$cur_ty),])
            (abounds: [$F: ::core::ops::FnMut(&$cur_ty) + ::core::marker::Send,])
            (ops_slot: [$F] [o])
            (st_slot: [] [])
            (ir_kind: (total no_flush no_timer Stateless none))
        }
    };

    // --- Fallible ---
    (try_map($f:expr) ($cur_ty:ty) [($F:ident, $T:ident, $U:ident) $($pool:tt)*]
        -> ($cb:ident $($ctx:tt)*)
    ) => {
        $crate::$cb! {
            $($ctx)*
            (next_ty: $T)
            (pool: [$($pool)*])
            (params: [$F $T])
            (sbounds: [$F: ::core::ops::FnMut($cur_ty) -> ::core::result::Result<$T, __Err>,])
            (abounds: [$F: ::core::ops::FnMut($cur_ty) -> ::core::result::Result<$T, __Err> + ::core::marker::Send, $T: ::core::marker::Send,])
            (ops_slot: [$F] [o])
            (st_slot: [] [])
            (ir_kind: (try_opt no_flush no_timer Fallible none))
        }
    };

    (try_filter($f:expr) ($cur_ty:ty) [($F:ident, $T:ident, $U:ident) $($pool:tt)*]
        -> ($cb:ident $($ctx:tt)*)
    ) => {
        $crate::$cb! {
            $($ctx)*
            (next_ty: $cur_ty)
            (pool: [$($pool)*])
            (params: [$F])
            (sbounds: [$F: ::core::ops::FnMut(&$cur_ty) -> ::core::result::Result<bool, __Err>,])
            (abounds: [$F: ::core::ops::FnMut(&$cur_ty) -> ::core::result::Result<bool, __Err> + ::core::marker::Send,])
            (ops_slot: [$F] [o])
            (st_slot: [] [])
            (ir_kind: (try_opt no_flush no_timer Fallible none))
        }
    };

    // --- 1-to-Many (FanOut) ---
    (flat_map($f:expr) ($cur_ty:ty) [($F:ident, $T:ident, $U:ident) $($pool:tt)*]
        -> ($cb:ident $($ctx:tt)*)
    ) => {
        $crate::$cb! {
            $($ctx)*
            (next_ty: <$T as ::core::iter::IntoIterator>::Item)
            (pool: [$($pool)*])
            (params: [$F $T])
            (sbounds: [$F: ::core::ops::FnMut($cur_ty) -> $T, $T: ::core::iter::IntoIterator,])
            (abounds: [
                $F: ::core::ops::FnMut($cur_ty) -> $T + ::core::marker::Send,
                $T: ::core::iter::IntoIterator,
                <$T as ::core::iter::IntoIterator>::IntoIter: ::core::marker::Send,
                <$T as ::core::iter::IntoIterator>::Item: ::core::marker::Send,
            ])
            (ops_slot: [$F] [o])
            (st_slot: [::core::option::Option<<$T as ::core::iter::IntoIterator>::IntoIter>] [s])
            (ir_kind: (fan_out no_flush no_timer FanOut none))
        }
    };

    (flatten() ($cur_ty:ty) [$($pool:tt)*]
        -> ($cb:ident $($ctx:tt)*)
    ) => {
        $crate::$cb! {
            $($ctx)*
            (next_ty: <$cur_ty as ::core::iter::IntoIterator>::Item)
            (pool: [$($pool)*])
            (params: [])
            (sbounds: [$cur_ty: ::core::iter::IntoIterator,])
            (abounds: [
                $cur_ty: ::core::iter::IntoIterator,
                <$cur_ty as ::core::iter::IntoIterator>::IntoIter: ::core::marker::Send,
                <$cur_ty as ::core::iter::IntoIterator>::Item: ::core::marker::Send,
            ])
            (ops_slot: [] [])
            (st_slot: [::core::option::Option<<$cur_ty as ::core::iter::IntoIterator>::IntoIter>] [s])
            (ir_kind: (fan_out no_flush no_timer FanOut none))
        }
    };

    // --- Slicing ---
    (take($n:expr) ($cur_ty:ty) [$($pool:tt)*]
        -> ($cb:ident $($ctx:tt)*)
    ) => {
        $crate::$cb! {
            $($ctx)*
            (next_ty: $cur_ty)
            (pool: [$($pool)*])
            (params: [])
            (sbounds: [])
            (abounds: [])
            (ops_slot: [] [])
            (st_slot: [usize] [s])
            (ir_kind: (take no_flush no_timer Slicing state_n))
        }
    };

    (skip($n:expr) ($cur_ty:ty) [$($pool:tt)*]
        -> ($cb:ident $($ctx:tt)*)
    ) => {
        $crate::$cb! {
            $($ctx)*
            (next_ty: $cur_ty)
            (pool: [$($pool)*])
            (params: [])
            (sbounds: [])
            (abounds: [])
            (ops_slot: [] [])
            (st_slot: [usize] [s])
            (ir_kind: (opt no_flush no_timer Slicing state_n))
        }
    };

    (take_while($f:expr) ($cur_ty:ty) [($F:ident, $T:ident, $U:ident) $($pool:tt)*]
        -> ($cb:ident $($ctx:tt)*)
    ) => {
        $crate::$cb! {
            $($ctx)*
            (next_ty: $cur_ty)
            (pool: [$($pool)*])
            (params: [$F])
            (sbounds: [$F: ::core::ops::FnMut(&$cur_ty) -> bool,])
            (abounds: [$F: ::core::ops::FnMut(&$cur_ty) -> bool + ::core::marker::Send,])
            (ops_slot: [$F] [o])
            (st_slot: [bool] [s])
            (ir_kind: (take_while no_flush no_timer Slicing none))
        }
    };

    (skip_while($f:expr) ($cur_ty:ty) [($F:ident, $T:ident, $U:ident) $($pool:tt)*]
        -> ($cb:ident $($ctx:tt)*)
    ) => {
        $crate::$cb! {
            $($ctx)*
            (next_ty: $cur_ty)
            (pool: [$($pool)*])
            (params: [$F])
            (sbounds: [$F: ::core::ops::FnMut(&$cur_ty) -> bool,])
            (abounds: [$F: ::core::ops::FnMut(&$cur_ty) -> bool + ::core::marker::Send,])
            (ops_slot: [$F] [o])
            (st_slot: [bool] [s])
            (ir_kind: (opt no_flush no_timer Slicing none))
        }
    };

    // --- Stateful ---
    (enumerate() ($cur_ty:ty) [$($pool:tt)*]
        -> ($cb:ident $($ctx:tt)*)
    ) => {
        $crate::$cb! {
            $($ctx)*
            (next_ty: (usize, $cur_ty))
            (pool: [$($pool)*])
            (params: [])
            (sbounds: [])
            (abounds: [])
            (ops_slot: [] [])
            (st_slot: [usize] [s])
            (ir_kind: (total no_flush no_timer Stateful none))
        }
    };

    (dedup() ($cur_ty:ty) [$($pool:tt)*]
        -> ($cb:ident $($ctx:tt)*)
    ) => {
        $crate::$cb! {
            $($ctx)*
            (next_ty: $cur_ty)
            (pool: [$($pool)*])
            (params: [])
            (sbounds: [$cur_ty: ::core::cmp::PartialEq + ::core::clone::Clone,])
            (abounds: [$cur_ty: ::core::cmp::PartialEq + ::core::clone::Clone + ::core::marker::Send,])
            (ops_slot: [] [])
            (st_slot: [::core::option::Option<$cur_ty>] [s])
            (ir_kind: (opt no_flush no_timer Stateful none))
        }
    };

    (scan($init:expr, $f:expr) ($cur_ty:ty) [($F:ident, $T:ident, $U:ident) $($pool:tt)*]
        -> ($cb:ident $($ctx:tt)*)
    ) => {
        $crate::$cb! {
            $($ctx)*
            (next_ty: $U)
            (pool: [$($pool)*])
            (params: [$F $T $U])
            (sbounds: [$F: ::core::ops::FnMut(&mut $T, $cur_ty) -> $U,])
            (abounds: [
                $F: ::core::ops::FnMut(&mut $T, $cur_ty) -> $U + ::core::marker::Send,
                $T: ::core::marker::Send,
                $U: ::core::marker::Send,
            ])
            (ops_slot: [$F] [o])
            (st_slot: [$T] [s])
            (ir_kind: (total no_flush no_timer Stateful none))
        }
    };

    // --- Reducing ---
    (reduce($init:expr, $f:expr) ($cur_ty:ty) [($F:ident, $T:ident, $U:ident) $($pool:tt)*]
        -> ($cb:ident $($ctx:tt)*)
    ) => {
        $crate::$cb! {
            $($ctx)*
            (next_ty: $T)
            (pool: [$($pool)*])
            (params: [$F $T])
            (sbounds: [$F: ::core::ops::FnMut(&mut $T, $cur_ty),])
            (abounds: [
                $F: ::core::ops::FnMut(&mut $T, $cur_ty) + ::core::marker::Send,
                $T: ::core::marker::Send,
            ])
            (ops_slot: [$F] [o])
            (st_slot: [::core::option::Option<$T>] [s])
            (ir_kind: (absorb flush_opt_val no_timer Reducing none))
        }
    };

    // --- Windowing ---
    (chunk($n:expr) ($cur_ty:ty) [$($pool:tt)*]
        -> ($cb:ident $($ctx:tt)*)
    ) => {
        $crate::$cb! {
            $($ctx)*
            (next_ty: $crate::__private::Vec<$cur_ty>)
            (pool: [$($pool)*])
            (params: [])
            (sbounds: [])
            (abounds: [])
            (ops_slot: [usize] [o])
            (st_slot: [::core::option::Option<$crate::__private::Vec<$cur_ty>>] [s])
            (ir_kind: (opt flush_opt_vec no_timer Windowing ops_n))
        }
    };

    (batch($n:expr) ($cur_ty:ty) [$($pool:tt)*]
        -> ($cb:ident $($ctx:tt)*)
    ) => {
        $crate::$cb! {
            $($ctx)*
            (next_ty: $crate::__private::Vec<$cur_ty>)
            (pool: [$($pool)*])
            (params: [])
            (sbounds: [])
            (abounds: [])
            (ops_slot: [usize] [o])
            (st_slot: [$crate::__private::Vec<$cur_ty>] [s])
            (ir_kind: (opt flush_clear_vec no_timer Windowing ops_n))
        }
    };

    (chunk_timeout($n:expr, $dur:expr) ($cur_ty:ty) [$($pool:tt)*]
        -> ($cb:ident $($ctx:tt)*)
    ) => {
        $crate::$cb! {
            $($ctx)*
            (next_ty: $crate::__private::Vec<$cur_ty>)
            (pool: [$($pool)*])
            (params: [])
            (sbounds: [])
            (abounds: [])
            (ops_slot: [usize] [o])
            (st_slot: [(
                ::core::option::Option<$crate::__private::Vec<$cur_ty>>,
                ::std::time::Duration,
                ::core::option::Option<::std::time::Instant>,
            )] [s])
            (ir_kind: (opt flush_timeout_vec deadline Windowing timeout))
        }
    };

    // --- Async ---
    (map_async($f:expr) ($cur_ty:ty) [($F:ident, $T:ident, $U:ident) $($pool:tt)*]
        -> ($cb:ident $($ctx:tt)*)
    ) => {
        $crate::$cb! {
            $($ctx)*
            (next_ty: $U)
            (pool: [$($pool)*])
            (params: [$F $T $U])
            (sbounds: [])
            (abounds: [
                $F: ::core::ops::FnMut($cur_ty) -> $T + ::core::marker::Send,
                $T: ::core::future::Future<Output = $U> + ::core::marker::Send,
                $U: ::core::marker::Send,
            ])
            (ops_slot: [$F] [o])
            (st_slot: [] [])
            (ir_kind: (total no_flush no_timer Async none))
        }
    };

    (and_then_async($f:expr) ($cur_ty:ty) [($F:ident, $T:ident, $U:ident) $($pool:tt)*]
        -> ($cb:ident $($ctx:tt)*)
    ) => {
        $crate::$cb! {
            $($ctx)*
            (next_ty: $U)
            (pool: [$($pool)*])
            (params: [$F $T $U])
            (sbounds: [])
            (abounds: [
                $F: ::core::ops::FnMut($cur_ty) -> $T + ::core::marker::Send,
                $T: ::core::future::Future<Output = ::core::result::Result<$U, __Err>> + ::core::marker::Send,
                $U: ::core::marker::Send,
            ])
            (ops_slot: [$F] [o])
            (st_slot: [] [])
            (ir_kind: (try_opt no_flush no_timer Async none))
        }
    };

    (filter_map_async($f:expr) ($cur_ty:ty) [($F:ident, $T:ident, $U:ident) $($pool:tt)*]
        -> ($cb:ident $($ctx:tt)*)
    ) => {
        $crate::$cb! {
            $($ctx)*
            (next_ty: $U)
            (pool: [$($pool)*])
            (params: [$F $T $U])
            (sbounds: [])
            (abounds: [
                $F: ::core::ops::FnMut($cur_ty) -> $T + ::core::marker::Send,
                $T: ::core::future::Future<Output = ::core::option::Option<$U>> + ::core::marker::Send,
                $U: ::core::marker::Send,
            ])
            (ops_slot: [$F] [o])
            (st_slot: [] [])
            (ir_kind: (opt no_flush no_timer Async none))
        }
    };

    (try_filter_map_async($f:expr) ($cur_ty:ty) [($F:ident, $T:ident, $U:ident) $($pool:tt)*]
        -> ($cb:ident $($ctx:tt)*)
    ) => {
        $crate::$cb! {
            $($ctx)*
            (next_ty: $U)
            (pool: [$($pool)*])
            (params: [$F $T $U])
            (sbounds: [])
            (abounds: [
                $F: ::core::ops::FnMut($cur_ty) -> $T + ::core::marker::Send,
                $T: ::core::future::Future<Output = ::core::result::Result<::core::option::Option<$U>, __Err>> + ::core::marker::Send,
                $U: ::core::marker::Send,
            ])
            (ops_slot: [$F] [o])
            (st_slot: [] [])
            (ir_kind: (try_opt no_flush no_timer Async none))
        }
    };

    // Pool exhaustion diagnostic (only reached when a closure stage hits an empty pool)
    ($op:ident $args:tt ($cur_ty:ty) [] -> ($cb:ident $($ctx:tt)*)) => {
        ::core::compile_error!(
            "xform!: single macro segment exceeded 64 closure stages; split sub-pipelines with `pipe(...)` or `.then(...)`"
        )
    };
}
