use xform::xform;

fn main() {
    let _pipe = xform!(u32 {
        bogus_operator(|x| x) =>
    });
}
