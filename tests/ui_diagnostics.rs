//! Compile-fail diagnostic tests verifying that `xform!` and `bt!` produce clear,
//! user-code-pointing compiler errors on type mismatches, unknown operators, missing `Clone`
//! bounds, and calling sync-only methods on `async_only` transducers.

#[test]
fn ui_compile_fail_diagnostics() {
    let t = trybuild::TestCases::new();
    t.compile_fail("tests/compile_fail/*.rs");
    #[cfg(feature = "bt")]
    t.compile_fail("tests/compile_fail_bt/*.rs");
    #[cfg(all(feature = "bt", feature = "tokio"))]
    t.compile_fail("tests/compile_fail_bt_tokio/*.rs");
}
