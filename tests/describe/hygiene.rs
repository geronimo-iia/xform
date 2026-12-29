#[allow(unused_imports)]
mod no_implicit_prelude_phase4_hygiene {
    #![no_implicit_prelude]

    extern crate xform;

    xform::define_transducer! {
        pub fn hygienic_named(): u32 => u32 {
            ["inc"] map(|x| x + 1) =>
        }
    }

    #[test]
    fn describe_compiles_without_implicit_prelude() {
        let p = xform::xform!(u32 {
            ["sub"] pipe(hygienic_named()) =>
            ["win"] chunk(2) =>
        });
        let desc = xform::Describe::describe(&p);
        let _mermaid = desc.to_mermaid();
        let _tree = desc.to_tree_string();
        ::core::assert_eq!(desc.stages.len(), 2);
    }
}
