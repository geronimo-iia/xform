use xform::xform;

fn wrong_err(x: u32) -> Result<u32, u16> {
    if x == 0 { Err(404) } else { Ok(x) }
}

fn main() {
    let _pipe = xform!(u32, &'static str {
        try_map(|x| wrong_err(x)) =>
    });
}
