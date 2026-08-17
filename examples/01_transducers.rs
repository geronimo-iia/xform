use xform::{Filter, FlatMap, Map, Reducer, Scan, Step, Take, TakeWhile, Transducer, transduce};

struct Collect<T>(std::marker::PhantomData<T>);
impl<T> Collect<T> {
    fn new() -> Self {
        Collect(std::marker::PhantomData)
    }
}
impl<T> Reducer<T> for Collect<T> {
    type Result = Vec<T>;
    fn init(&self) -> Vec<T> {
        vec![]
    }
    fn step(&mut self, mut acc: Vec<T>, x: T) -> Step<Vec<T>> {
        acc.push(x);
        Step::Continue(acc)
    }
    fn complete(&mut self, acc: Vec<T>) -> Vec<T> {
        acc
    }
}

fn main() {
    let doubled = transduce(Map(|x: i32| x * 2).apply(Collect::new()), [1, 2, 3, 4, 5]);
    println!("map(double):          {:?}", doubled);

    let evens = transduce(
        Filter(|x: &i32| x % 2 == 0).apply(Collect::new()),
        [1, 2, 3, 4, 5],
    );
    println!("filter(even):         {:?}", evens);

    let sums = transduce(
        Scan {
            init: 0i32,
            f: |acc, x| acc + x,
        }
        .apply(Collect::new()),
        [1, 2, 3, 4],
    );
    println!("scan(sum):            {:?}", sums);

    let first3 = transduce(Take(3).apply(Collect::new()), [10, 20, 30, 40, 50]);
    println!("take(3):              {:?}", first3);

    let pos = transduce(
        TakeWhile(|x: &i32| *x > 0).apply(Collect::new()),
        [3, 2, 1, -1, 5],
    );
    println!("take_while(pos):      {:?}", pos);

    let pairs = transduce(
        FlatMap(|x: i32| vec![x, x * 10]).apply(Collect::new()),
        [1, 2, 3],
    );
    println!("flat_map(pair):       {:?}", pairs);

    // Nested: filter(even) → map(×2). Apply chain is inside-out.
    let even_doubled = transduce(
        Filter(|x: &i32| x % 2 == 0).apply(Map(|x: i32| x * 2).apply(Collect::new())),
        [1, 2, 3, 4, 5],
    );
    println!("filter(even)→map(×2): {:?}", even_doubled);
}
