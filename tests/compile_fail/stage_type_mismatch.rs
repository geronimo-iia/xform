use xform::xform;

fn main() {
    let _pipe = xform!(u32 {
        map(|x| x + 1) =>
        map(|s: String| s.len()) =>
    });
}
