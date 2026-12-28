//! Compile-fail diagnostic tests verifying that `xform!` produces clear, user-closure-pointing
//! compiler errors on stage type mismatches, error type mismatches, and calling sync-only methods
//! on an `async_only` pipeline.

#[test]
fn ui_compile_fail_diagnostics() {
    let t = trybuild::TestCases::new();
    t.compile_fail("tests/compile_fail/*.rs");
}
