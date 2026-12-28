mod no_implicit_prelude_phase2_hygiene {
    #![no_implicit_prelude]

    ::xform::define_transducer! {
        pub(super) fn sub_stage(): u32 => u32 {
            ["dedup"] dedup() =>
            ["scan"]  scan(0_u32, |acc, x| {
                *acc += x;
                *acc
            }) =>
        }
    }

    #[test]
    fn all_phase2_ops_compile_and_run_without_implicit_prelude() {
        let p = ::xform::xform!(u32 {
            skip(1) =>
            skip_while(|x| *x < 2) =>
            take_while(|x| *x < 100) =>
            take(5) =>
            pipe(sub_stage()) =>
            enumerate() =>
            map(|(i, v)| v + (i.count_ones())) =>
            chunk(2) =>
            flat_map(|c| c) =>
            batch(2) =>
            flat_map(|b| b) =>
            fold(0_u32, |acc, x| *acc += x) =>
        });
        let res = ::xform::SyncTransducer::collect_sync(p, [0, 1, 2, 2, 3, 4, 5, 200]);
        ::core::assert!(::core::matches!(res, ::core::result::Result::Ok(_)));
    }
}
