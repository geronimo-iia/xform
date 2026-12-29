use xform::xform;

fn main() {
    let _pipe = xform!(u32, &'static str {
        try_map(|x| if x == 0 { Err(404_u16) } else { Ok(x) }) =>
    });
}
