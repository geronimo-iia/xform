mod no_implicit_prelude_bt {
    #![no_implicit_prelude]

    ::xform::define_btree! {
        pub(super) fn clean_bt(min: u32): u32, &'static str {
            ["root"] sequence [
                ["min"] condition(move |x| *x >= min),
                ["inc"] try_action(|x| {
                    *x += 1;
                    ::core::result::Result::Ok(::xform::bt::BtStatus::Success)
                }),
            ]
        }
    }

    #[test]
    fn bt_compiles_and_runs_without_implicit_prelude() {
        let out = ::xform::SyncTransducer::collect_sync(clean_bt(5), [3_u32, 5_u32]);
        ::core::assert!(::core::matches!(
            out,
            ::core::result::Result::Ok(ref v) if v.len() == 2
        ));
    }

    #[cfg(feature = "tokio")]
    #[allow(dead_code)]
    pub fn build_tokio_bt() -> impl ::xform::AsyncTransducer<
        (u32, u32),
        Out = ::xform::bt::Tick<(u32, u32)>,
        Err = ::core::convert::Infallible,
    > + ::xform::Describe {
        ::xform::bt!((u32, u32) {
            ["t"] timeout(
                ::core::time::Duration::from_millis(50),
                ["r"] parallel_race([
                    ["d"] delay_async(
                        ::core::time::Duration::from_millis(10),
                        action(|_| ::xform::bt::BtStatus::Success),
                    ),
                    ["j"] parallel_join(
                        1,
                        |(a, b)| (a, b),
                        |a, b| (a, b),
                        ::xform::bt!(u32 { action(|_| ::xform::bt::BtStatus::Success) }),
                        ::xform::bt!(u32 { action(|_| ::xform::bt::BtStatus::Failure) }),
                    ),
                ]),
            )
        })
    }
}
