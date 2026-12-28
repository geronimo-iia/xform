mod no_implicit_prelude_hygiene {
    #![no_implicit_prelude]

    ::xform::define_transducer! {
        pub(super) fn clean_hygiene(add: u32,): u32 => Result<u32, &'static str> {
            ["dup"] flat_map(|x| [x, x]) =>
            ["add"] map(move |x| x + add) =>
            ["ok"]  try_map(::core::result::Result::Ok) =>
        }
    }

    #[test]
    fn runs_without_implicit_prelude() {
        let mut iter = ::xform::SyncTransducer::into_iter_sync(clean_hygiene(5), [1]);
        ::core::assert!(::core::matches!(
            ::core::iter::Iterator::next(&mut iter),
            ::core::option::Option::Some(::core::result::Result::Ok(6))
        ));
        ::core::assert!(::core::matches!(
            ::core::iter::Iterator::next(&mut iter),
            ::core::option::Option::Some(::core::result::Result::Ok(6))
        ));
        ::core::assert!(::core::matches!(
            ::core::iter::Iterator::next(&mut iter),
            ::core::option::Option::None
        ));
    }
}
