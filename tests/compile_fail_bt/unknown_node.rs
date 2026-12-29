use xform::bt;

fn main() {
    let _tree = bt!(u32 {
        bogus_bt_node(|x| x)
    });
}
