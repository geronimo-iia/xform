use alloc::vec;
use alloc::vec::Vec;
use core::future::Future;
use core::ops::ControlFlow;

use xform::{AsyncTransducer, StepFlow, SyncTransducer, xform};

use super::helpers::assert_all_four_drivers_eq;

#[test]
fn custom_manual_transducer_impl_composes_via_default_trait_bridges() {
    struct ManualDoubler;

    impl SyncTransducer<u32> for ManualDoubler {
        type Out = u32;
        type Err = &'static str;

        fn push_sync<F>(&mut self, val: u32, mut on_item: F) -> Result<StepFlow, Self::Err>
        where
            F: FnMut(Self::Out) -> Result<ControlFlow<()>, Self::Err>,
        {
            if val == 99 {
                return Err("manual_err");
            }
            Ok(StepFlow::from_sink(on_item(val * 2)?))
        }

        fn flush_sync<F>(&mut self, mut on_item: F) -> Result<StepFlow, Self::Err>
        where
            F: FnMut(Self::Out) -> Result<ControlFlow<()>, Self::Err>,
        {
            Ok(StepFlow::from_sink(on_item(1000)?))
        }

        fn into_iter_sync<I>(
            mut self,
            upstream: I,
        ) -> impl Iterator<Item = Result<Self::Out, Self::Err>>
        where
            I: IntoIterator<Item = u32>,
        {
            let mut out = Vec::new();
            if let Err(e) = self.drive_sync(upstream, |v| {
                out.push(Ok(v));
                Ok(ControlFlow::Continue(()))
            }) {
                out.push(Err(e));
            }
            out.into_iter()
        }
    }

    #[allow(clippy::manual_async_fn)]
    impl AsyncTransducer<u32> for ManualDoubler {
        type Out = u32;
        type Err = &'static str;

        fn push_async<F, Fut>(
            &mut self,
            val: u32,
            mut on_item: F,
        ) -> impl Future<Output = Result<StepFlow, Self::Err>> + Send
        where
            F: FnMut(Self::Out) -> Fut + Send,
            Fut: Future<Output = Result<ControlFlow<()>, Self::Err>> + Send,
        {
            async move {
                if val == 99 {
                    return Err("manual_err");
                }
                Ok(StepFlow::from_sink(on_item(val * 2).await?))
            }
        }

        fn flush_async<F, Fut>(
            &mut self,
            mut on_item: F,
        ) -> impl Future<Output = Result<StepFlow, Self::Err>> + Send
        where
            F: FnMut(Self::Out) -> Fut + Send,
            Fut: Future<Output = Result<ControlFlow<()>, Self::Err>> + Send,
        {
            async move { Ok(StepFlow::from_sink(on_item(1000).await?)) }
        }
    }

    let ok_seq = assert_all_four_drivers_eq("manual_bridge_ok", &[1_u32, 2, 3], || {
        xform!(u32, &'static str {
            map(|x| x + 1) =>
            pipe(ManualDoubler) =>
            chunk(2) =>
        })
    });
    assert_eq!(ok_seq, vec![Ok(vec![4, 6]), Ok(vec![8, 1000])]);

    let err_seq = assert_all_four_drivers_eq("manual_bridge_err", &[1_u32, 98, 2], || {
        xform!(u32, &'static str { map(|x| x + 1) => }).then(ManualDoubler)
    });
    assert_eq!(err_seq, vec![Ok(4), Err("manual_err")]);
}
