#![deny(missing_docs)]
//! Derive macro for `xform::Describe` introspection.
//!
//! Supports `#[describe(kind = "...", name = "...", config = "...")]`:
//! - `kind`: one of `"Stateless"`, `"Stateful"`, `"Terminating"`, `"Composite"`,
//!   `"Decorator"`, `"FanOut"` (defaults to `"Stateless"`).
//! - `name`: human-readable node name (defaults to the Rust type identifier).
//! - `config`: Rust type implementing `schemars::JsonSchema` used to populate
//!   `Descriptor::params_schema` when `xform`'s `schema` feature is enabled.

use proc_macro::TokenStream;
use quote::quote;
use syn::{
    DeriveInput, Expr, ExprLit, Lit, Meta, Token, Type, parse_macro_input, punctuated::Punctuated,
};

/// Derive `xform::Describe` for a struct or enum.
///
/// # Attributes
///
/// Configure the generated [`Descriptor`](https://docs.rs/xform/latest/xform/struct.Descriptor.html)
/// via `#[describe(...)]`:
///
/// - `name = "my_node"` — overrides the default name (the type's identifier).
/// - `kind = "Stateful"` — sets `NodeKind` (`"Stateless"`, `"Stateful"`, `"Terminating"`,
///   `"Composite"`, `"Decorator"`, or `"FanOut"`). Defaults to `"Stateless"`.
/// - `config = "MyConfig"` — when `xform`'s `schema` feature is enabled, populates
///   `params_schema` from `schemars::schema_for!(MyConfig)`.
#[proc_macro_derive(Describe, attributes(describe))]
pub fn derive_describe(input: TokenStream) -> TokenStream {
    let input = parse_macro_input!(input as DeriveInput);
    match expand_describe(&input) {
        Ok(tokens) => tokens.into(),
        Err(err) => err.to_compile_error().into(),
    }
}

fn expand_describe(input: &DeriveInput) -> syn::Result<proc_macro2::TokenStream> {
    let ident = &input.ident;
    let mut name: Option<String> = None;
    let mut kind: Option<syn::Ident> = None;
    let mut config: Option<Type> = None;

    for attr in &input.attrs {
        if !attr.path().is_ident("describe") {
            continue;
        }
        let nested = attr.parse_args_with(Punctuated::<Meta, Token![,]>::parse_terminated)?;
        for meta in nested {
            let Meta::NameValue(nv) = meta else {
                return Err(syn::Error::new_spanned(
                    meta,
                    "expected `name = \"...\"`, `kind = \"...\"`, or `config = \"...\"`",
                ));
            };
            let value = match &nv.value {
                Expr::Lit(ExprLit {
                    lit: Lit::Str(s), ..
                }) => s,
                other => {
                    return Err(syn::Error::new_spanned(other, "expected a string literal"));
                }
            };

            if nv.path.is_ident("name") {
                if name.is_some() {
                    return Err(syn::Error::new_spanned(
                        &nv.path,
                        "duplicate `name` attribute",
                    ));
                }
                name = Some(value.value());
            } else if nv.path.is_ident("kind") {
                if kind.is_some() {
                    return Err(syn::Error::new_spanned(
                        &nv.path,
                        "duplicate `kind` attribute",
                    ));
                }
                let kind_str = value.value();
                match kind_str.as_str() {
                    "Stateless" | "Stateful" | "Terminating" | "Composite" | "Decorator"
                    | "FanOut" => {
                        kind = Some(syn::Ident::new(&kind_str, value.span()));
                    }
                    _ => {
                        return Err(syn::Error::new_spanned(
                            value,
                            "unknown `kind`; expected one of: Stateless, Stateful, Terminating, Composite, Decorator, FanOut",
                        ));
                    }
                }
            } else if nv.path.is_ident("config") {
                if config.is_some() {
                    return Err(syn::Error::new_spanned(
                        &nv.path,
                        "duplicate `config` attribute",
                    ));
                }
                let ty: Type = value.parse()?;
                config = Some(ty);
            } else {
                return Err(syn::Error::new_spanned(
                    &nv.path,
                    "unknown `#[describe(...)]` key; expected `name`, `kind`, or `config`",
                ));
            }
        }
    }

    let name_str = name.unwrap_or_else(|| ident.to_string());
    let kind_ident = kind.unwrap_or_else(|| syn::Ident::new("Stateless", ident.span()));

    let schema_stmt = if cfg!(feature = "schema") {
        if let Some(config_ty) = config {
            quote! {
                desc = desc.with_params_schema(::xform::__private::schema_for_type::<#config_ty>());
            }
        } else {
            quote! {}
        }
    } else {
        quote! {}
    };

    let (impl_generics, ty_generics, where_clause) = input.generics.split_for_impl();

    Ok(quote! {
        impl #impl_generics ::xform::Describe for #ident #ty_generics #where_clause {
            fn describe(&self) -> ::xform::Descriptor {
                #[allow(unused_mut)]
                let mut desc = ::xform::Descriptor::new(
                    #name_str,
                    ::xform::NodeKind::#kind_ident,
                );
                #schema_stmt
                desc
            }
        }
    })
}
