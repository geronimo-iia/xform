# Adding an Operator

Adding a segment operator touches four files: `src/traits/builder.rs`, `src/macros/frontend.rs`, `src/macros/ops_meta.rs`, and `src/macros/ops_eval.rs`. `analyze.rs`, `push.rs`, `pull.rs`, `async_impl.rs`, and `describe.rs` require no edits unless the operator introduces a new step kind or flush kind.

The example below adds a synchronous stateful operator `dedup_by(key_fn)` that drops consecutive items whose projected key `K: PartialEq` matches the previous key.

## 1. Classify the operator

Map the operator onto the orthogonal IR tags from [Architecture and stage IR](01-architecture-and-stage-ir.md):

- Mode: `sync_and_async`
- Step kind: `opt` (`__xform_op_eval!` returns `Option<Cur>`)
- Flush kind: `no_flush`
- Timer kind: `no_timer`
- Describe / detail: `Stateful` / `none`
- Pool generics: `$F` (key closure), `$T` (key type `K`)
- Tuple slots: `ops = [$F] [o]`, `state = [Option<$T>] [s]`

## 2. Add the builder witness (`src/traits/builder.rs`)

Add a method on `FusedBuilder` matching the canonical operator name so `@build_chain` (`$acc.$op($($args)*)`) binds closure types automatically. The tuple elements appended to `ops` and `state` must match `ops_slot` and `st_slot` in `ops_meta.rs`:

```rust
#[inline(always)]
#[allow(clippy::inline_always)]
pub fn dedup_by<Key, F>(
    self,
    f: F,
) -> FusedBuilder<In, Cur, Err, (Ops, F), (State, Option<Key>)>
where
    F: FnMut(&Cur) -> Key,
    Key: PartialEq,
{
    FusedBuilder {
        ops: (self.ops, f),
        state: (self.state, None),
        _marker: PhantomData,
    }
}
```

## 3. Register syntax (`src/macros/frontend.rs`)

Add one arm to `@normalize` in `__xform_frontend!`:

```rust
(@normalize $t:tt $c:tt $m:ident $hp:ident [$($acc:tt)*] [[($($l:literal)?) dedup_by($f:expr $(,)?)] $($rest:tt)*]) => {
    $crate::__xform_frontend! { @normalize $t $c $m $hp [$($acc)* [($($l)?) "dedup_by" dedup_by($f)]] [$($rest)*] }
};
```

For an async-only operator, replace `$m:ident` with `$_m:ident` and pass `async_only` in the recursive call. To add an alias (such as `unique_by`), add a second arm emitting `"unique_by" dedup_by($f)`.

## 4. Add metadata (`src/macros/ops_meta.rs`)

Add one arm to `__xform_op_meta!`. List every generic parameter used in `next_ty`, `sbounds`, `abounds`, `ops_slot`, or `st_slot` inside `(params: [...])`, add `+ ::core::marker::Send` to every state or output type in `abounds`, and qualify all `::core::...` paths:

```rust
(dedup_by($f:expr) ($cur_ty:ty) [($F:ident, $T:ident, $U:ident) $($pool:tt)*]
    -> ($cb:ident $($ctx:tt)*)
) => {
    $crate::$cb! {
        $($ctx)*
        (next_ty: $cur_ty)
        (pool: [$($pool)*])
        (params: [$F $T])
        (sbounds: [$F: ::core::ops::FnMut(&$cur_ty) -> $T, $T: ::core::cmp::PartialEq,])
        (abounds: [
            $F: ::core::ops::FnMut(&$cur_ty) -> $T + ::core::marker::Send,
            $T: ::core::cmp::PartialEq + ::core::marker::Send,
        ])
        (ops_slot: [$F] [o])
        (st_slot: [::core::option::Option<$T>] [s])
        (ir_kind: (opt no_flush no_timer Stateful none))
    }
};
```

## 5. Add the shared evaluator (`src/macros/ops_eval.rs`)

Add one arm to `__xform_op_eval!` returning `Option<Cur>`. Scope all borrows of `$self.0.ops`, `$self.0.state`, and `&$val` inside an inner block so `$val` moves cleanly into `Option::Some($val)`:

```rust
($self:ident, $val:ident, $od:tt, $sd:tt, dedup_by($f:expr)) => {{
    let __is_dup = {
        let __key = ($crate::__xform_slot!($self.0.ops, $od))(&$val);
        let __last = &mut ($crate::__xform_slot!($self.0.state, $sd));
        let __dup = match __last.as_ref() {
            ::core::option::Option::Some(__prev) => *__prev == __key,
            ::core::option::Option::None => false,
        };
        if !__dup {
            *__last = ::core::option::Option::Some(__key);
        }
        __dup
    };
    if __is_dup {
        ::core::option::Option::None
    } else {
        ::core::option::Option::Some($val)
    }
}};
```

## 6. Verification

Add coverage for:
- Differential parity across `push_sync`, `into_iter_sync`, `push_async`, and `into_stream` (`tests/differential/oracle.rs`).
- `#![no_implicit_prelude]` compilation (`tests/differential/hygiene.rs`).
- `Describe` metadata output (`tests/describe/`).

Run the full check suite:

```bash
cargo fmt --check
cargo check --no-default-features --features alloc
cargo clippy --all-targets -- -D warnings
cargo clippy --all-targets --all-features -- -D warnings
RUSTDOCFLAGS="-D warnings" cargo doc --no-deps --all-features
cargo test --all-features
cargo test --doc --all-features
```
