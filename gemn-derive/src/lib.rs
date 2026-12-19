//! Generate only descriptions and accessors. All data stays in the host model.
#![forbid(unsafe_code)]
use proc_macro::TokenStream;
use quote::quote;
use syn::{Data, DeriveInput, Fields, parse_macro_input};

#[proc_macro_derive(Trace)]
pub fn trace(input: TokenStream) -> TokenStream {
    expand(parse_macro_input!(input as DeriveInput), false)
}

#[proc_macro_derive(GemModel, attributes(writable, inspect))]
pub fn model(input: TokenStream) -> TokenStream {
    expand(parse_macro_input!(input as DeriveInput), true)
}

fn expand(input: DeriveInput, model: bool) -> TokenStream {
    let name = &input.ident;
    let (imp, ty, where_clause) = input.generics.split_for_impl();
    let Data::Struct(data) = &input.data else {
        return syn::Error::new_spanned(name, "expected a struct")
            .to_compile_error()
            .into();
    };
    let Fields::Named(fields) = &data.fields else {
        return syn::Error::new_spanned(name, "use named fields")
            .to_compile_error()
            .into();
    };
    let mut read = Vec::new();
    let mut write = Vec::new();
    for field in &fields.named {
        let key = field.ident.as_ref().unwrap();
        if !model {
            read.push(quote!{
                row.fields.push((::std::borrow::Cow::Borrowed(stringify!(#key)),::gemn::debug::Value::bits(&self.#key)));
            });
            continue;
        }
        let mut writable = false;
        for attr in field.attrs.iter().filter(|a| a.path().is_ident("writable")) {
            if writable || !matches!(attr.meta, syn::Meta::Path(_)) {
                return syn::Error::new_spanned(attr, "use a single #[writable] with no arguments")
                    .to_compile_error()
                    .into();
            }
            writable = true;
        }
        let mut skip = false;
        for attr in field.attrs.iter().filter(|a| a.path().is_ident("inspect")) {
            if let Err(err) = attr.parse_nested_meta(|meta| {
                if !meta.path.is_ident("skip") || writable {
                    return Err(meta.error("expected #[inspect(skip)] on a non-writable field"));
                }
                skip = true;
                Ok(())
            }) {
                return err.to_compile_error().into();
            }
        }
        if skip {
            continue;
        }
        if writable {
            read.push(
                quote! {visit(stringify!(#key),::gemn::debug::Value::bits(&self.#key),true);},
            );
            write.push(
                quote! {stringify!(#key)=>::gemn::debug::Writable::set(&mut self.#key, value),},
            );
        } else {
            read.push(quote! {::gemn::debug::Inspect::visit(&self.#key,stringify!(#key),visit);});
        }
    }
    if model {
        quote! {
            impl #imp ::gemn::debug::Schema for #name #ty #where_clause {
                fn fields(&self,visit:&mut dyn FnMut(&str,u64,bool)) {#(#read)*}
                fn change(&mut self,name:&str,value:u64)->Result<(),::gemn::Error> {
                    match name {
                        #(#write)*
                        _=>Err(::gemn::Error::Invalid(format!("unknown or read-only field {name}")))
                    }
                }
            }
        }
        .into()
    } else {
        quote! {
            impl #imp ::gemn::Trace for #name #ty #where_clause {
                const KIND:&'static str=stringify!(#name);
                fn encode(&self,row:&mut ::gemn::trace::Record){ #(#read)* }
            }
        }
        .into()
    }
}
