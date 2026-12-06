//! `#[derive(Command)]`: the name an observer reports a command by, of a struct or, by delegation, of an aggregate's
//! enum of commands; `#[derive(Decide)]`: that enum routed to the decision of each variant's type.
use proc_macro2::TokenStream;
use quote::{format_ident, quote};
use syn::{Data, DataEnum, DeriveInput, Error, Fields, Ident, LitStr, Type, ext::IdentExt, parse_quote};

/// `impl ::cqrsx_core::domain::command::Command` for a struct: the type's name; for an enum whose every variant carries
/// one command type, the name of the variant's type, by delegation.
pub(crate) fn expand_command(input: &DeriveInput) -> syn::Result<TokenStream> {
    match &input.data {
        Data::Struct(_) => {}
        Data::Enum(data) => return expand_command_enum(input, data),
        Data::Union(_) => {
            return Err(Error::new_spanned(
                &input.ident,
                "`#[derive(Command)]` goes on a struct or an enum of command types",
            ));
        }
    }
    let ident = &input.ident;
    let name = LitStr::new(&ident.unraw().to_string(), ident.span());
    let (impl_generics, type_generics, where_clause) = input.generics.split_for_impl();
    Ok(quote! {
        #[automatically_derived]
        impl #impl_generics ::cqrsx_core::domain::command::Command for #ident #type_generics #where_clause {
            fn name(&self) -> &'static str {
                #name
            }
        }
    })
}

/// The variant and the command type of every variant of an enum of commands: `Variant(CommandType)`.
fn variants(data: &DataEnum) -> syn::Result<Vec<(&Ident, &Type)>> {
    data.variants
        .iter()
        .map(|variant| {
            let mut types = variant.fields.iter().map(|field| &field.ty);
            match (&variant.fields, types.next(), types.next()) {
                (Fields::Unnamed(_), Some(ty), None) => Ok((&variant.ident, ty)),
                _ => Err(Error::new_spanned(
                    variant,
                    "every variant carries one command type: `Variant(CommandType)`",
                )),
            }
        })
        .collect()
}

/// `impl ::cqrsx_core::domain::command::Command` for an enum whose every variant carries one command type: the name
/// of a value is that of its variant's command, where every variant's type has the trait.
fn expand_command_enum(input: &DeriveInput, data: &DataEnum) -> syn::Result<TokenStream> {
    let variants = variants(data)?;
    let ident = &input.ident;
    let mut info = input.generics.clone();
    let predicates = &mut info.make_where_clause().predicates;
    for (_, command) in &variants {
        predicates.push(parse_quote!(#command: ::cqrsx_core::domain::command::Command));
    }
    let (info_generics, type_generics, info_where) = info.split_for_impl();
    let names = variants.iter().map(|(variant, _)| {
        quote! { Self::#variant(ref command) => ::cqrsx_core::domain::command::Command::name(command), }
    });
    Ok(quote! {
        #[automatically_derived]
        impl #info_generics ::cqrsx_core::domain::command::Command for #ident #type_generics #info_where {
            fn name(&self) -> &'static str {
                match *self { #(#names)* }
            }
        }
    })
}

/// For an enum whose every variant carries one command type: `impl<A> ::cqrsx_core::domain::command::Decide<A>` where
/// every variant's type decides `A` (a `match` that hands each variant to its type's `decide`).
pub(crate) fn expand_decide(input: &DeriveInput) -> syn::Result<TokenStream> {
    let Data::Enum(data) = &input.data else {
        return Err(Error::new_spanned(
            &input.ident,
            "`#[derive(Decide)]` goes on an enum of command types: write `Decide<A>` by hand for a struct",
        ));
    };
    let variants = variants(data)?;
    let ident = &input.ident;
    let aggregate = format_ident!("__A");
    let mut generics = input.generics.clone();
    generics.params.push(parse_quote!(#aggregate));
    let predicates = &mut generics.make_where_clause().predicates;
    predicates.push(parse_quote!(#aggregate: ::cqrsx_core::domain::aggregate::Aggregate));
    for (_, command) in &variants {
        predicates.push(parse_quote!(#command: ::cqrsx_core::domain::command::Decide<#aggregate>));
    }
    let (impl_generics, _, where_clause) = generics.split_for_impl();
    let (_, type_generics, _) = input.generics.split_for_impl();
    let decide = if variants.is_empty() {
        quote! {
            let _ = (state, rules);
            match self {}
        }
    } else {
        let arms = variants.iter().map(|(variant, _)| {
            quote! {
                Self::#variant(command) => ::cqrsx_core::domain::command::Decide::<#aggregate>::decide(command, state, rules),
            }
        });
        quote! { match self { #(#arms)* } }
    };
    Ok(quote! {
        #[automatically_derived]
        impl #impl_generics ::cqrsx_core::domain::command::Decide<#aggregate> for #ident #type_generics #where_clause {
            fn decide(
                self,
                state: &#aggregate,
                rules: &<#aggregate as ::cqrsx_core::domain::aggregate::Aggregate>::Rules,
            ) -> ::core::result::Result<
                <#aggregate as ::cqrsx_core::domain::aggregate::Aggregate>::Event,
                <#aggregate as ::cqrsx_core::domain::aggregate::Aggregate>::Rejection,
            > {
                #decide
            }
        }
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use syn::parse_quote;

    fn refusal(result: syn::Result<TokenStream>) -> String {
        result.err().map(|error| error.to_string()).unwrap_or_default()
    }

    #[test]
    fn a_command_reports_the_name_of_its_type() {
        let expanded = expand_command(&parse_quote! {
            #[derive(Clone)]
            pub struct CancelBooking {
                pub seat: String,
                pub fan_id: FanId,
                pub cancellation_id: Uuid,
            }
        })
        .unwrap();
        let expected = quote! {
            #[automatically_derived]
            impl ::cqrsx_core::domain::command::Command for CancelBooking {
                fn name(&self) -> &'static str {
                    "CancelBooking"
                }
            }
        };
        assert_eq!(expanded.to_string(), expected.to_string());
    }

    #[test]
    fn a_raw_name_is_reported_without_its_prefix_and_a_generic_command_keeps_its_parameters() {
        let expanded = expand_command(&parse_quote! { struct r#Ping; }).unwrap().to_string();
        assert!(expanded.contains("\"Ping\""), "{expanded}");
        let generic = expand_command(&parse_quote! { struct Wrap<'a, T: Clone>(&'a T) where T: Send; }).unwrap();
        let expected = quote! {
            impl<'a, T: Clone> ::cqrsx_core::domain::command::Command for Wrap<'a, T> where T: Send
        };
        assert!(generic.to_string().contains(&expected.to_string()), "{generic}");
    }

    #[test]
    fn a_command_is_a_struct_or_an_enum_of_command_types() {
        assert_eq!(
            refusal(expand_command(&parse_quote! { union Command { a: u32 } })),
            "`#[derive(Command)]` goes on a struct or an enum of command types"
        );
        assert!(expand_command(&parse_quote! { struct Book(FanId); }).is_ok());
    }

    #[test]
    fn an_enum_of_commands_routes_every_variant_to_its_decision() {
        let expanded = expand_decide(&parse_quote! {
            #[derive(Clone)]
            pub enum ConcertCommand {
                BookSeat(BookSeat),
                CancelBooking(commands::CancelBooking),
            }
        })
        .unwrap();
        let expected = quote! {
            #[automatically_derived]
            impl<__A> ::cqrsx_core::domain::command::Decide<__A> for ConcertCommand
            where
                __A: ::cqrsx_core::domain::aggregate::Aggregate,
                BookSeat: ::cqrsx_core::domain::command::Decide<__A>,
                commands::CancelBooking: ::cqrsx_core::domain::command::Decide<__A>
            {
                fn decide(
                    self,
                    state: &__A,
                    rules: &<__A as ::cqrsx_core::domain::aggregate::Aggregate>::Rules,
                ) -> ::core::result::Result<
                    <__A as ::cqrsx_core::domain::aggregate::Aggregate>::Event,
                    <__A as ::cqrsx_core::domain::aggregate::Aggregate>::Rejection,
                > {
                    match self {
                        Self::BookSeat(command) => ::cqrsx_core::domain::command::Decide::<__A>::decide(command, state, rules),
                        Self::CancelBooking(command) => ::cqrsx_core::domain::command::Decide::<__A>::decide(command, state, rules),
                    }
                }
            }
        };
        assert_eq!(expanded.to_string(), expected.to_string());
    }

    #[test]
    fn an_enum_of_commands_reports_every_variant_by_the_name_of_its_command() {
        let expanded = expand_command(&parse_quote! {
            #[derive(Clone)]
            pub enum ConcertCommand {
                BookSeat(BookSeat),
                CancelBooking(commands::CancelBooking),
            }
        })
        .unwrap();
        let expected = quote! {
            #[automatically_derived]
            impl ::cqrsx_core::domain::command::Command for ConcertCommand
            where
                BookSeat: ::cqrsx_core::domain::command::Command,
                commands::CancelBooking: ::cqrsx_core::domain::command::Command
            {
                fn name(&self) -> &'static str {
                    match *self {
                        Self::BookSeat(ref command) => ::cqrsx_core::domain::command::Command::name(command),
                        Self::CancelBooking(ref command) => ::cqrsx_core::domain::command::Command::name(command),
                    }
                }
            }
        };
        assert_eq!(expanded.to_string(), expected.to_string());
    }

    #[test]
    fn a_generic_enum_of_commands_keeps_its_parameters_and_bounds_next_to_the_aggregate() {
        let input: DeriveInput = parse_quote! {
            enum Wrapped<'a, T: Clone> where T: Send { One(Note<'a, T>) }
        };
        let expanded = expand_decide(&input).unwrap().to_string();
        let decide = quote! {
            impl<'a, T: Clone, __A> ::cqrsx_core::domain::command::Decide<__A> for Wrapped<'a, T>
            where
                T: Send,
                __A: ::cqrsx_core::domain::aggregate::Aggregate,
                Note<'a, T>: ::cqrsx_core::domain::command::Decide<__A>
        };
        assert!(expanded.contains(&decide.to_string()), "{expanded}");
        let expanded = expand_command(&input).unwrap().to_string();
        let info = quote! {
            impl<'a, T: Clone> ::cqrsx_core::domain::command::Command for Wrapped<'a, T>
            where
                T: Send,
                Note<'a, T>: ::cqrsx_core::domain::command::Command
        };
        assert!(expanded.contains(&info.to_string()), "{expanded}");
    }

    #[test]
    fn an_enum_of_commands_without_variants_decides_nothing() {
        let input: DeriveInput = parse_quote! { enum Nothing {} };
        let expanded = expand_decide(&input).unwrap().to_string();
        let decide = quote! { let _ = (state, rules); match self {} };
        assert!(expanded.contains(&decide.to_string()), "{expanded}");
        let expanded = expand_command(&input).unwrap().to_string();
        assert!(
            expanded.contains(&quote! { fn name(&self) -> &'static str { match *self {} } }.to_string()),
            "{expanded}"
        );
    }

    #[test]
    fn every_variant_carries_one_command_type_and_decide_goes_on_an_enum() {
        let message = "every variant carries one command type: `Variant(CommandType)`";
        for expand in [expand_command, expand_decide] {
            assert_eq!(
                refusal(expand(&parse_quote! { enum Command { Book { seat: String } } })),
                message
            );
            assert_eq!(refusal(expand(&parse_quote! { enum Command { Book } })), message);
            assert_eq!(
                refusal(expand(&parse_quote! { enum Command { Book(BookSeat, Seat) } })),
                message
            );
        }
        let message = "`#[derive(Decide)]` goes on an enum of command types: write `Decide<A>` by hand for a struct";
        assert_eq!(refusal(expand_decide(&parse_quote! { struct BookSeat; })), message);
        assert_eq!(refusal(expand_decide(&parse_quote! { union BookSeat { a: u32 } })), message);
    }

    #[test]
    fn a_command_and_a_decide_enum_expand_the_same_variants() {
        let input: DeriveInput = parse_quote! { enum Command { Book(BookSeat), Cancel(CancelBooking) } };
        let (info, decide) = (
            expand_command(&input).unwrap().to_string(),
            expand_decide(&input).unwrap().to_string(),
        );
        for variant in ["Self :: Book", "Self :: Cancel"] {
            assert!(info.contains(variant) && decide.contains(variant), "{info} {decide}");
        }
    }
}
