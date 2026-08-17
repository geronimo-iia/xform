use xform::driver::{Driver, IterDriver};
use xform::{Reducer, Step};

struct Sum;
impl Reducer<i32> for Sum {
    type Result = i32;
    fn init(&self) -> i32 {
        0
    }
    fn step(&mut self, acc: i32, x: i32) -> Step<i32> {
        Step::Continue(acc + x)
    }
    fn complete(&mut self, acc: i32) -> i32 {
        acc
    }
}

fn main() {
    let total = IterDriver(vec![1i32, 2, 3, 4, 5]).run(Sum);
    println!("IterDriver sum([1..5]):       {total}");

    let total2 = IterDriver(vec![10i32, 20, 30]).run(Sum);
    println!("IterDriver sum([10,20,30]):   {total2}");

    #[cfg(feature = "channel")]
    {
        use xform::driver::ChannelDriver;
        let (tx, rx) = std::sync::mpsc::channel::<i32>();
        tx.send(100).unwrap();
        tx.send(200).unwrap();
        tx.send(300).unwrap();
        drop(tx);
        let total = ChannelDriver::new(rx).run(Sum);
        println!("ChannelDriver sum([100..300]): {total}");
    }
    #[cfg(not(feature = "channel"))]
    println!("ChannelDriver: build with --features channel");

    #[cfg(feature = "async")]
    {
        use xform::driver::TokioChannelDriver;
        let rt = tokio::runtime::Runtime::new().unwrap();
        rt.block_on(async {
            let (tx, rx) = tokio::sync::mpsc::unbounded_channel::<i32>();
            tx.send(1000).unwrap();
            tx.send(2000).unwrap();
            tx.send(3000).unwrap();
            drop(tx);
            let total = TokioChannelDriver::new(rx).run(Sum).await;
            println!("TokioChannelDriver sum([1k..3k]): {total}");
        });
    }
    #[cfg(not(feature = "async"))]
    println!("TokioChannelDriver: build with --features async");
}
