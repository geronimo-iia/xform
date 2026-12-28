//! `no_implicit_prelude` hygiene tests.

#[allow(unused_extern_crates)]
mod no_implicit_prelude_phase3_hygiene {
    #![no_implicit_prelude]

    extern crate std;
    extern crate tokio;
    extern crate xform;

    #[::core::prelude::v1::test]
    fn chunk_timeout_compiles_without_implicit_prelude() {
        let rt = tokio::runtime::Builder::new_current_thread()
            .build()
            .expect("rt");
        rt.block_on(async {
            let mut pipe = xform::xform!(u32 {
                ["win"] chunk_timeout(2, ::std::time::Duration::from_millis(10)) =>
            });
            let mut out = ::std::vec::Vec::new();
            let _ = xform::AsyncTransducer::push_async(&mut pipe, 7, |b| {
                out.push(b);
                async { ::core::result::Result::Ok(::core::ops::ControlFlow::Continue(())) }
            })
            .await;
            let dl = xform::AsyncTransducer::next_deadline(&pipe).expect("armed");
            let _ = xform::AsyncTransducer::poll_timeout_async(&mut pipe, dl, |b| {
                out.push(b);
                async { ::core::result::Result::Ok(::core::ops::ControlFlow::Continue(())) }
            })
            .await;
            ::core::assert_eq!(out, ::std::vec![::std::vec![7]]);
        });
    }
}
