//! `#[aggregate(name = "…", version = N)]`: the stored name of an aggregate, the version of its state, and the test of
//! the sample of its snapshot that the aggregate requires.
use crate::attribute::{Pairs, not_empty, once, required};
use proc_macro2::{Literal, TokenStream};
use quote::quote;
use syn::{Error, ImplItem, ItemImpl, Path, Type, parse_quote};

/// The `impl` of the aggregate `implementation` with `const TYPE: &'static str = "…";` and
/// `const STATE_VERSION: i32 = N;` from the `arguments` of its `#[aggregate(name = "…", version = N)]`, and next to it
/// a reference to the test of the sample of its snapshot: `test = path` of the arguments, `tests::snapshot_sample` by
/// default. The reference is compiled with the tests only, where it fails when the test is not written.
pub(crate) fn expand_aggregate(arguments: TokenStream, mut implementation: ItemImpl) -> syn::Result<TokenStream> {
    once(&implementation.attrs, "aggregate")?;
    let attribute = Pairs::parse_arguments(arguments, "aggregate", &["name", "version", "test"])?;
    let name = required(attribute.string("name")?, "aggregate", "name")?;
    let version = required(attribute.integer("version")?, "aggregate", "version")?;
    let name = not_empty(name, "the aggregate name must not be empty")?;
    let number: i32 = version.base10_parse()?;
    if number <= 0 {
        return Err(Error::new(version.span(), "the version of the state must be positive"));
    }
    let not_a_path = "`test` takes the path of a function";
    let test = attribute
        .type_of("test")
        .map_err(|error| Error::new(error.span(), not_a_path))?;
    let test: Path = match test {
        None => parse_quote! { tests::snapshot_sample },
        Some(Type::Path(path)) if path.qself.is_none() => path.path,
        Some(other) => return Err(Error::new_spanned(other, not_a_path)),
    };
    if !matches!(implementation.trait_, Some((None, _, _))) {
        return Err(Error::new_spanned(
            &implementation.self_ty,
            "`#[aggregate]` goes on `impl Aggregate for Type`",
        ));
    }
    if let Some((written, key)) = implementation.items.iter().find_map(|item| match item {
        ImplItem::Const(constant) if constant.ident == "TYPE" => Some((&constant.ident, "name")),
        ImplItem::Const(constant) if constant.ident == "STATE_VERSION" => Some((&constant.ident, "version")),
        _ => None,
    }) {
        return Err(Error::new_spanned(
            written,
            format!("`{written}` is the `{key}` of `#[aggregate]`: remove this line"),
        ));
    }
    let number = Literal::i32_unsuffixed(number);
    let constants: [ImplItem; 2] = [
        parse_quote! { const TYPE: &'static str = #name; },
        parse_quote! { const STATE_VERSION: i32 = #number; },
    ];
    implementation.items.splice(0..0, constants);
    // Names the test without calling it: a test that is not written, or that its module does not show (a function of
    // `mod tests` without `pub(super)`), does not compile.
    Ok(quote! {
        #implementation

        #[cfg(test)]
        const _: () = {
            let _ = #test;
        };
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Expands an `impl` written with its `#[aggregate(…)]`, as an application writes it: the arguments of the first
    /// such attribute go to the macro, the `impl` without it.
    fn expand(mut implementation: ItemImpl) -> syn::Result<TokenStream> {
        let at = implementation
            .attrs
            .iter()
            .position(|attribute| attribute.path().is_ident("aggregate"));
        let arguments = match at.map(|at| implementation.attrs.remove(at).meta) {
            Some(syn::Meta::List(list)) => list.tokens,
            _ => TokenStream::new(),
        };
        expand_aggregate(arguments, implementation)
    }

    fn refusal(implementation: ItemImpl) -> String {
        expand(implementation)
            .err()
            .map(|error| error.to_string())
            .unwrap_or_default()
    }

    #[test]
    fn an_aggregate_gets_its_name_and_the_version_of_its_state_and_requires_the_test_of_its_snapshot_sample() {
        let expanded = expand(parse_quote! {
            #[aggregate(name = "Concert", version = 2)]
            impl Aggregate for Concert {
                type Id = ConcertId;
                fn apply(&mut self, event: ConcertEvent) {}
            }
        })
        .unwrap();
        let expected = quote! {
            impl Aggregate for Concert {
                const TYPE: &'static str = "Concert";
                const STATE_VERSION: i32 = 2;
                type Id = ConcertId;
                fn apply(&mut self, event: ConcertEvent) {}
            }

            #[cfg(test)]
            const _: () = {
                let _ = tests::snapshot_sample;
            };
        };
        assert_eq!(expanded.to_string(), expected.to_string());
    }

    #[test]
    fn the_test_may_be_another_function_and_the_impl_keeps_its_attributes_and_any_type() {
        let expanded = expand(parse_quote! {
            #[doc = "The box office."]
            #[aggregate(test = self::checks::office_snapshot, version = 1, name = "BoxOffice")]
            impl<T> cqrsx_core::domain::aggregate::Aggregate for crate::office::BoxOffice<T> where T: Clone {}
        })
        .unwrap();
        let expected = quote! {
            #[doc = "The box office."]
            impl<T> cqrsx_core::domain::aggregate::Aggregate for crate::office::BoxOffice<T> where T: Clone {
                const TYPE: &'static str = "BoxOffice";
                const STATE_VERSION: i32 = 1;
            }

            #[cfg(test)]
            const _: () = {
                let _ = self::checks::office_snapshot;
            };
        };
        assert_eq!(expanded.to_string(), expected.to_string());
    }

    #[test]
    fn an_aggregate_has_one_aggregate_attribute_with_a_name_and_a_positive_version() {
        assert_eq!(
            refusal(parse_quote! {
                #[aggregate(name = "Concert", version = 1)]
                #[aggregate(name = "Concert", version = 2)]
                impl Aggregate for Concert {}
            }),
            "`#[aggregate]` is given twice"
        );
        assert_eq!(
            refusal(parse_quote! { #[aggregate] impl Aggregate for Concert {} }),
            "`#[aggregate]` needs `name`"
        );
        assert_eq!(
            refusal(parse_quote! { #[aggregate(version = 2)] impl Aggregate for Concert {} }),
            "`#[aggregate]` needs `name`"
        );
        assert_eq!(
            refusal(parse_quote! { #[aggregate(name = "Concert", test = tests::state)] impl Aggregate for Concert {} }),
            "`#[aggregate]` needs `version`"
        );
        assert_eq!(
            refusal(parse_quote! { #[aggregate(name = "", version = 2)] impl Aggregate for Concert {} }),
            "the aggregate name must not be empty"
        );
        assert_eq!(
            refusal(parse_quote! { #[aggregate(name = Concert, version = 2)] impl Aggregate for Concert {} }),
            "`name` takes a string literal"
        );
        assert_eq!(
            refusal(parse_quote! { #[aggregate(name = "Concert", version = 0)] impl Aggregate for Concert {} }),
            "the version of the state must be positive"
        );
        assert_eq!(
            refusal(parse_quote! { #[aggregate(name = "Concert", version = -1)] impl Aggregate for Concert {} }),
            "the version of the state must be positive"
        );
        assert_eq!(
            refusal(parse_quote! { #[aggregate(name = "Concert", version = 3_000_000_000)] impl Aggregate for Concert {} }),
            "number too large to fit in target type"
        );
        assert_eq!(
            refusal(parse_quote! { #[aggregate(name = "Concert", version = "2")] impl Aggregate for Concert {} }),
            "`version` takes an integer literal"
        );
    }

    #[test]
    fn the_test_is_the_path_of_a_function() {
        let path = "`test` takes the path of a function";
        assert_eq!(
            refusal(
                parse_quote! { #[aggregate(name = "Concert", version = 2, test = "tests::state")] impl Aggregate for Concert {} }
            ),
            path
        );
        assert_eq!(
            refusal(
                parse_quote! { #[aggregate(name = "Concert", version = 2, test = &tests::state)] impl Aggregate for Concert {} }
            ),
            path
        );
        assert_eq!(
            refusal(parse_quote! {
                #[aggregate(name = "Concert", version = 2, test = <Concert as Checked>::state)]
                impl Aggregate for Concert {}
            }),
            path
        );
    }

    #[test]
    fn the_aggregate_attribute_refuses_unknown_and_repeated_keys() {
        assert_eq!(
            refusal(parse_quote! { #[aggregate(name = "Concert", version = 2, state = "{}")] impl Aggregate for Concert {} }),
            "unknown key in `#[aggregate]`: expected `name` or `version` or `test`"
        );
        assert_eq!(
            refusal(parse_quote! { #[aggregate(name = "Concert", name = "Hall", version = 2)] impl Aggregate for Concert {} }),
            "`name` is given twice"
        );
        assert_eq!(
            refusal(parse_quote! { #[aggregate(name = "Concert", version = 2, version = 3)] impl Aggregate for Concert {} }),
            "`version` is given twice"
        );
        assert_eq!(
            refusal(
                parse_quote! { #[aggregate(name = "Concert", version = 2, test = a, test = b)] impl Aggregate for Concert {} }
            ),
            "`test` is given twice"
        );
    }

    #[test]
    fn the_name_and_the_version_of_the_state_are_written_once() {
        assert_eq!(
            refusal(parse_quote! {
                #[aggregate(name = "Concert", version = 2)]
                impl Aggregate for Concert {
                    const TYPE: &'static str = "Concert";
                }
            }),
            "`TYPE` is the `name` of `#[aggregate]`: remove this line"
        );
        assert_eq!(
            refusal(parse_quote! {
                #[aggregate(name = "Concert", version = 2)]
                impl Aggregate for Concert {
                    type Id = ConcertId;
                    const STATE_VERSION: i32 = 2;
                }
            }),
            "`STATE_VERSION` is the `version` of `#[aggregate]`: remove this line"
        );
    }

    #[test]
    fn the_aggregate_attribute_goes_on_the_impl_of_a_trait() {
        let on = "`#[aggregate]` goes on `impl Aggregate for Type`";
        assert_eq!(
            refusal(parse_quote! { #[aggregate(name = "Concert", version = 2)] impl Concert {} }),
            on
        );
        assert_eq!(
            refusal(parse_quote! { #[aggregate(name = "Concert", version = 2)] impl !Aggregate for Concert {} }),
            on
        );
    }
}
