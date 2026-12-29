use xform::define_transducer;

define_transducer! {
    pub fn packet_enricher(min_score: u32, batch_size: usize): u32 => Result<Vec<u32>, &'static str> {
        ["validate"] filter(move |x| *x >= min_score) =>
        ["decode"]   try_map(|x| if x == 999 { Err("bad") } else { Ok(x * 2) }) =>
        ["batch"]    chunk(batch_size) =>
    }
}

define_transducer! {
    pub async fn remote_scorer(): u32 => Result<u32, &'static str> {
        ["rpc"] and_then_async(|x| async move {
            if x == 0 {
                Err("zero")
            } else {
                Ok(x + 10)
            }
        }) =>
    }
}

define_transducer! {
    pub struct NamedStructPipe(limit: usize): u32 => u32 {
        ["limit"] take(limit) =>
        ["sum"]   fold(0u32, |acc, x| *acc += x) =>
    }
}

define_transducer! {
    pub async struct NamedAsyncStructPipe(): u32 => u32 {
        ["async_inc"] map_async(|x| async move { x + 1 }) =>
    }
}
