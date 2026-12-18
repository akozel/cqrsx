//! `#[event(…)]`: the stored name, version and format chain of one event type, and the test of its sample that the
//! type requires; `#[derive(Events)]`: an aggregate's enum of events, stored as the JSON of each variant's struct and
//! decoded by the stored format.
use crate::attribute::{Off, Pairs, not_empty, once, required, required_test};
use proc_macro2::{Literal, TokenStream};
use quote::quote;
use syn::{Data, DeriveInput, Error, Fields, Generics, Ident, Path, Type, parse_quote};

/// Whether a type has parameters of any kind or a `where` clause.
fn has_parameters(generics: &Generics) -> bool {
    !generics.params.is_empty() || generics.where_clause.is_some()
}

/// `impl ::cqrsx_core::domain::event::Event` for the type `input` from the `arguments` of its
/// `#[event(name = "…", version = N)]` and, for a later version, `previous = Type`: the constants, the formats the
/// type reads and how it decodes them. Next to it, a reference to the test of the sample of the type: `test = path` of
/// the arguments, `tests::event_sample` by default; and for a later version, to the test of its upcast,
/// `tests::event_upcast`. `test = false` requires neither. The references are compiled with the tests only, where they
/// fail when a test is not written.
pub(crate) fn expand_event(arguments: TokenStream, input: &DeriveInput) -> syn::Result<TokenStream> {
    once(&input.attrs, "event")?;
    let attribute = Pairs::parse_arguments(arguments, "event", &["name", "version", "previous", "test"])?;
    let name = required(attribute.string("name")?, "event", "name")?;
    let version = required(attribute.integer("version")?, "event", "version")?;
    let previous = attribute.type_of("previous")?;
    let test = attribute.test(parse_quote! { tests::event_sample }, Off::Allowed)?;
    let name = not_empty(name, "the event name must not be empty")?;
    if name.value().contains([';', '|']) {
        return Err(Error::new(name.span(), "the event name must not contain `;` or `|`"));
    }
    let number: i32 = version.base10_parse()?;
    if number <= 0 {
        return Err(Error::new(version.span(), "the event version must be positive"));
    }
    if has_parameters(&input.generics) {
        return Err(Error::new_spanned(
            &input.ident,
            "`#[event]` goes on a type without parameters: an event type is one stored format",
        ));
    }
    let number = Literal::i32_unsuffixed(number);
    let ident = &input.ident;
    let own = quote! { ::cqrsx_core::domain::event::EventFormat { event_type: #name, event_version: #number } };
    let upcast: Option<Path> = test
        .as_ref()
        .and(previous.as_ref())
        .map(|_| parse_quote! { tests::event_upcast });
    let test = required_test(test.as_ref());
    let upcast = required_test(upcast.as_ref());
    let Some(previous) = previous else {
        return Ok(quote! {
            #[automatically_derived]
            impl ::cqrsx_core::domain::event::Event for #ident {
                const TYPE: &'static str = #name;
                const VERSION: i32 = #number;
                const FORMATS: &'static [::cqrsx_core::domain::event::EventFormat<'static>] = &[#own];
                fn decode(
                    format: ::cqrsx_core::domain::event::EventFormat<'_>,
                    payload: &str,
                    _: &::cqrsx_core::domain::event::Stored<'_>,
                ) -> ::core::result::Result<Self, ::cqrsx_core::domain::event::DecodeError> {
                    if format.event_type == Self::TYPE && format.event_version == Self::VERSION {
                        ::cqrsx_core::__private::decode_payload(payload)
                    } else {
                        ::core::result::Result::Err(::cqrsx_core::domain::event::DecodeError::unknown(format))
                    }
                }
            }
            const _: () = assert!(
                <#ident as ::cqrsx_core::domain::event::Event>::VERSION == 1,
                "the first version of an event is 1"
            );
            #test
        });
    };
    Ok(quote! {
        #[automatically_derived]
        impl ::cqrsx_core::domain::event::Event for #ident {
            const TYPE: &'static str = #name;
            const VERSION: i32 = #number;
            const FORMATS: &'static [::cqrsx_core::domain::event::EventFormat<'static>] = &{
                const PREVIOUS: &[::cqrsx_core::domain::event::EventFormat<'static>] =
                    <#previous as ::cqrsx_core::domain::event::Event>::FORMATS;
                let mut all = [#own; PREVIOUS.len() + 1];
                let mut i = 0;
                while i < PREVIOUS.len() {
                    all[i] = PREVIOUS[i];
                    i += 1;
                }
                all
            };
            fn decode(
                format: ::cqrsx_core::domain::event::EventFormat<'_>,
                payload: &str,
                stored: &::cqrsx_core::domain::event::Stored<'_>,
            ) -> ::core::result::Result<Self, ::cqrsx_core::domain::event::DecodeError> {
                if format.event_type == Self::TYPE && format.event_version == Self::VERSION {
                    return ::cqrsx_core::__private::decode_payload(payload);
                }
                <#previous as ::cqrsx_core::domain::event::Event>::decode(format, payload, stored)
                    .map(|previous| <Self as ::cqrsx_core::domain::event::Step<#previous>>::step(previous, stored))
            }
        }
        const _: () = assert!(
            <#previous as ::cqrsx_core::domain::event::Event>::VERSION + 1
                == <#ident as ::cqrsx_core::domain::event::Event>::VERSION,
            "the previous version of an event is exactly one less"
        );
        #test
        #upcast
    })
}

/// `impl ::cqrsx_core::domain::event::Events` for an enum whose every variant carries one event type: the name and
/// the version of a value are the `Event` of its variant's type, the journal stores the JSON of the variant's struct
/// and the stored format picks the variant to decode.
pub(crate) fn expand_events(input: &DeriveInput) -> syn::Result<TokenStream> {
    let Data::Enum(data) = &input.data else {
        return Err(Error::new_spanned(
            &input.ident,
            "`#[derive(Events)]` goes on an enum of event types",
        ));
    };
    if has_parameters(&input.generics) {
        return Err(Error::new_spanned(
            &input.ident,
            "`#[derive(Events)]` goes on an enum without parameters: its stored formats are a constant",
        ));
    }
    let payloads = data
        .variants
        .iter()
        .map(|variant| {
            let mut types = variant.fields.iter().map(|field| &field.ty);
            match (&variant.fields, types.next(), types.next()) {
                (Fields::Unnamed(_), Some(ty), None) => Ok((&variant.ident, ty)),
                _ => Err(Error::new_spanned(
                    variant,
                    "every variant carries one event type: `Variant(EventType)`",
                )),
            }
        })
        .collect::<syn::Result<Vec<_>>>()?;
    let ident = &input.ident;
    let body = if payloads.is_empty() { empty_body() } else { body(&payloads) };
    Ok(quote! {
        #[automatically_derived]
        impl ::cqrsx_core::domain::event::Events for #ident {
            #body
        }
        const _: () = assert!(
            ::cqrsx_core::__private::distinct(<#ident as ::cqrsx_core::domain::event::Events>::FORMATS),
            "two events of the enum are stored under one name and version"
        );
    })
}

/// The items of the `Events` of an enum with variants.
fn body(payloads: &[(&Ident, &Type)]) -> TokenStream {
    let constant = |name: &str| {
        let name = quote::format_ident!("{name}");
        payloads.iter().map(move |(variant, payload)| {
            quote! { Self::#variant(_) => <#payload as ::cqrsx_core::domain::event::Event>::#name, }
        })
    };
    let (names, versions) = (constant("TYPE"), constant("VERSION"));
    let lengths = payloads
        .iter()
        .map(|(_, payload)| quote! { + <#payload as ::cqrsx_core::domain::event::Event>::FORMATS.len() });
    let copies = payloads.iter().map(|(_, payload)| {
        quote! {
            {
                let part = <#payload as ::cqrsx_core::domain::event::Event>::FORMATS;
                let mut i = 0;
                while i < part.len() {
                    all[at] = part[i];
                    at += 1;
                    i += 1;
                }
            }
        }
    });
    let encodes = payloads
        .iter()
        .map(|(variant, _)| quote! { Self::#variant(event) => ::cqrsx_core::__private::encode_payload(event), });
    let decodes = payloads.iter().map(|(variant, payload)| {
        quote! {
            if ::cqrsx_core::__private::reads(<#payload as ::cqrsx_core::domain::event::Event>::FORMATS, format) {
                return <#payload as ::cqrsx_core::domain::event::Event>::decode(format, payload, stored)
                    .map(Self::#variant);
            }
        }
    });
    quote! {
        const FORMATS: &'static [::cqrsx_core::domain::event::EventFormat<'static>] = &{
            const LEN: usize = 0 #(#lengths)*;
            let mut all = [::cqrsx_core::domain::event::EventFormat { event_type: "", event_version: 0 }; LEN];
            let mut at = 0;
            #(#copies)*
            all
        };
        fn event_type(&self) -> &'static str {
            match *self { #(#names)* }
        }
        fn event_version(&self) -> i32 {
            match *self { #(#versions)* }
        }
        fn encode(&self) -> ::core::result::Result<::std::string::String, ::cqrsx_core::__private::serde_json::Error> {
            match self { #(#encodes)* }
        }
        fn decode(
            format: ::cqrsx_core::domain::event::EventFormat<'_>,
            payload: &str,
            stored: &::cqrsx_core::domain::event::Stored<'_>,
        ) -> ::core::result::Result<Self, ::cqrsx_core::domain::event::DecodeError> {
            #(#decodes)*
            ::core::result::Result::Err(::cqrsx_core::domain::event::DecodeError::unknown(format))
        }
    }
}

/// The items of the `Events` of an enum without variants: it lists no format and decodes nothing.
fn empty_body() -> TokenStream {
    quote! {
        const FORMATS: &'static [::cqrsx_core::domain::event::EventFormat<'static>] = &[];
        fn event_type(&self) -> &'static str {
            match *self {}
        }
        fn event_version(&self) -> i32 {
            match *self {}
        }
        fn encode(&self) -> ::core::result::Result<::std::string::String, ::cqrsx_core::__private::serde_json::Error> {
            match *self {}
        }
        fn decode(
            format: ::cqrsx_core::domain::event::EventFormat<'_>,
            _payload: &str,
            _stored: &::cqrsx_core::domain::event::Stored<'_>,
        ) -> ::core::result::Result<Self, ::cqrsx_core::domain::event::DecodeError> {
            ::core::result::Result::Err(::cqrsx_core::domain::event::DecodeError::unknown(format))
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::attribute::apart;
    use syn::parse_quote;

    fn refusal(result: syn::Result<TokenStream>) -> String {
        result.err().map(|error| error.to_string()).unwrap_or_default()
    }

    /// Expands a type written with its `#[event(…)]`, as an application writes it.
    fn expand(input: DeriveInput) -> syn::Result<TokenStream> {
        let (arguments, input) = apart(input, "event");
        expand_event(arguments, &input)
    }

    #[test]
    fn an_event_type_gets_its_format_and_reads_it() {
        let expanded = expand(parse_quote! {
            #[derive(Clone)]
            #[event(name = "BookingCancelled", version = 1)]
            pub struct BookingCancelled { pub seat: String }
        })
        .unwrap();
        let expected = quote! {
            #[automatically_derived]
            impl ::cqrsx_core::domain::event::Event for BookingCancelled {
                const TYPE: &'static str = "BookingCancelled";
                const VERSION: i32 = 1;
                const FORMATS: &'static [::cqrsx_core::domain::event::EventFormat<'static>] = &[
                    ::cqrsx_core::domain::event::EventFormat { event_type: "BookingCancelled", event_version: 1 }
                ];
                fn decode(
                    format: ::cqrsx_core::domain::event::EventFormat<'_>,
                    payload: &str,
                    _: &::cqrsx_core::domain::event::Stored<'_>,
                ) -> ::core::result::Result<Self, ::cqrsx_core::domain::event::DecodeError> {
                    if format.event_type == Self::TYPE && format.event_version == Self::VERSION {
                        ::cqrsx_core::__private::decode_payload(payload)
                    } else {
                        ::core::result::Result::Err(::cqrsx_core::domain::event::DecodeError::unknown(format))
                    }
                }
            }
            const _: () = assert!(
                <BookingCancelled as ::cqrsx_core::domain::event::Event>::VERSION == 1,
                "the first version of an event is 1"
            );
            #[cfg(test)]
            const _: () = {
                let _ = tests::event_sample;
            };
        };
        assert_eq!(expanded.to_string(), expected.to_string());
    }

    /// The tail of an expansion after its `impl`: the checks of the chain and the reference to the test.
    fn after_the_impl(input: DeriveInput) -> String {
        let expanded = expand(input).unwrap().to_string();
        let at = expanded.find("const _ :").unwrap_or_default();
        expanded[at..].to_owned()
    }

    #[test]
    fn the_test_of_the_sample_may_be_another_function_or_none_and_a_later_version_requires_the_test_of_its_upcast() {
        let first = quote! {
            const _: () = assert!(
                <Booked as ::cqrsx_core::domain::event::Event>::VERSION == 1,
                "the first version of an event is 1"
            );
        };
        assert_eq!(
            after_the_impl(parse_quote! {
                #[event(test = self::checks::booked_sample, name = "Booked", version = 1)]
                struct Booked;
            }),
            quote! {
                #first
                #[cfg(test)]
                const _: () = {
                    let _ = self::checks::booked_sample;
                };
            }
            .to_string()
        );
        assert_eq!(
            after_the_impl(parse_quote! { #[event(name = "Booked", version = 1, test = false)] struct Booked; }),
            first.to_string()
        );
        let chain = quote! {
            const _: () = assert!(
                <BookedV1 as ::cqrsx_core::domain::event::Event>::VERSION + 1
                    == <Booked as ::cqrsx_core::domain::event::Event>::VERSION,
                "the previous version of an event is exactly one less"
            );
        };
        assert_eq!(
            after_the_impl(parse_quote! {
                #[event(name = "Booked", version = 2, previous = BookedV1, test = checks::booked_sample)]
                struct Booked;
            }),
            quote! {
                #chain
                #[cfg(test)]
                const _: () = {
                    let _ = checks::booked_sample;
                };
                #[cfg(test)]
                const _: () = {
                    let _ = tests::event_upcast;
                };
            }
            .to_string(),
            "the test of the upcast keeps its name"
        );
        assert_eq!(
            after_the_impl(
                parse_quote! { #[event(name = "Booked", version = 2, previous = BookedV1, test = false)] struct Booked; }
            ),
            chain.to_string()
        );
    }

    #[test]
    fn the_test_of_the_sample_is_the_path_of_a_function_or_false() {
        let message = "`test` takes the path of a function or `false`";
        for input in [
            parse_quote! { #[event(name = "Booked", version = 1, test = true)] struct Booked; },
            parse_quote! { #[event(name = "Booked", version = 1, test = "tests::sample")] struct Booked; },
            parse_quote! { #[event(name = "Booked", version = 1, test = &tests::sample)] struct Booked; },
            parse_quote! { #[event(name = "Booked", version = 1, test = <Booked as Checked>::sample)] struct Booked; },
        ] {
            assert_eq!(refusal(expand(input)), message);
        }
        assert_eq!(
            refusal(expand(
                parse_quote! { #[event(name = "Booked", version = 1, test = a, test = b)] struct Booked; }
            )),
            "`test` is given twice"
        );
    }

    #[test]
    fn a_later_version_reads_the_formats_of_its_previous_one_through_a_step() {
        for previous in [parse_quote! { SeatBookedV1 }, parse_quote! { events::v1::SeatBookedV1 }] {
            let previous: syn::Type = previous;
            let input: DeriveInput = parse_quote! {
                #[event(name = "SeatBooked", version = 2, previous = #previous)]
                pub struct SeatBooked { pub seat: String }
            };
            let expected = quote! {
                #[automatically_derived]
                impl ::cqrsx_core::domain::event::Event for SeatBooked {
                    const TYPE: &'static str = "SeatBooked";
                    const VERSION: i32 = 2;
                    const FORMATS: &'static [::cqrsx_core::domain::event::EventFormat<'static>] = &{
                        const PREVIOUS: &[::cqrsx_core::domain::event::EventFormat<'static>] =
                            <#previous as ::cqrsx_core::domain::event::Event>::FORMATS;
                        let mut all = [
                            ::cqrsx_core::domain::event::EventFormat { event_type: "SeatBooked", event_version: 2 };
                            PREVIOUS.len() + 1
                        ];
                        let mut i = 0;
                        while i < PREVIOUS.len() {
                            all[i] = PREVIOUS[i];
                            i += 1;
                        }
                        all
                    };
                    fn decode(
                        format: ::cqrsx_core::domain::event::EventFormat<'_>,
                        payload: &str,
                        stored: &::cqrsx_core::domain::event::Stored<'_>,
                    ) -> ::core::result::Result<Self, ::cqrsx_core::domain::event::DecodeError> {
                        if format.event_type == Self::TYPE && format.event_version == Self::VERSION {
                            return ::cqrsx_core::__private::decode_payload(payload);
                        }
                        <#previous as ::cqrsx_core::domain::event::Event>::decode(format, payload, stored)
                            .map(|previous| <Self as ::cqrsx_core::domain::event::Step<#previous>>::step(previous, stored))
                    }
                }
                const _: () = assert!(
                    <#previous as ::cqrsx_core::domain::event::Event>::VERSION + 1
                        == <SeatBooked as ::cqrsx_core::domain::event::Event>::VERSION,
                    "the previous version of an event is exactly one less"
                );
                #[cfg(test)]
                const _: () = {
                    let _ = tests::event_sample;
                };
                #[cfg(test)]
                const _: () = {
                    let _ = tests::event_upcast;
                };
            };
            assert_eq!(expand(input).unwrap().to_string(), expected.to_string());
        }
    }

    #[test]
    fn a_generic_event_type_is_refused() {
        let message = "`#[event]` goes on a type without parameters: an event type is one stored format";
        for input in [
            parse_quote! { #[event(name = "Wrapped", version = 1)] struct Wrapped<T>(T); },
            parse_quote! { #[event(name = "Wrapped", version = 1)] struct Wrapped<'a>(&'a str); },
            parse_quote! { #[event(name = "Wrapped", version = 1)] struct Wrapped<const N: usize>([u8; N]); },
            parse_quote! { #[event(name = "Wrapped", version = 1)] struct Wrapped(u8) where u8: Copy; },
        ] {
            assert_eq!(refusal(expand(input)), message);
        }
    }

    #[test]
    fn an_event_type_has_one_event_attribute() {
        assert_eq!(
            refusal(expand(parse_quote! {
                #[event(name = "Booked", version = 1)]
                #[event(name = "Booked", version = 2)]
                struct Booked;
            })),
            "`#[event]` is given twice"
        );
        assert_eq!(
            refusal(expand(parse_quote! { #[event] #[serde(tag = "type")] struct Booked; })),
            "`#[event]` needs `name`"
        );
    }

    #[test]
    fn the_event_attribute_needs_a_name_that_is_not_empty_and_a_version() {
        assert_eq!(
            refusal(expand(parse_quote! { #[event(version = 1)] struct Booked; })),
            "`#[event]` needs `name`"
        );
        assert_eq!(
            refusal(expand(parse_quote! { #[event(name = "Booked")] struct Booked; })),
            "`#[event]` needs `version`"
        );
        assert_eq!(
            refusal(expand(parse_quote! { #[event(name = "", version = 1)] struct Booked; })),
            "the event name must not be empty"
        );
    }

    #[test]
    fn the_event_attribute_refuses_unknown_keys_repeated_keys_and_other_literals() {
        assert_eq!(
            refusal(expand(parse_quote! { #[event(name = "Booked", type = "x")] struct Booked; })),
            "unknown key in `#[event]`: expected `name` or `version` or `previous` or `test`"
        );
        assert_eq!(
            refusal(expand(
                parse_quote! { #[event(name = "Booked", version = 1, version = 2)] struct Booked; }
            )),
            "`version` is given twice"
        );
        assert_eq!(
            refusal(expand(
                parse_quote! { #[event(name = "B", version = 2, previous = A, previous = C)] struct Booked; }
            )),
            "`previous` is given twice"
        );
        assert_eq!(
            refusal(expand(
                parse_quote! { #[event(name = "Booked", version = "1.0")] struct Booked; }
            )),
            "`version` takes an integer literal"
        );
        assert_eq!(
            refusal(expand(parse_quote! { #[event(name = 7, version = 1)] struct Booked; })),
            "`name` takes a string literal"
        );
        assert_eq!(
            refusal(expand(
                parse_quote! { #[event(name = "Booked", version = 2, previous = "BookedV1")] struct Booked; }
            )),
            "`previous` takes a type"
        );
        assert_eq!(
            refusal(expand(parse_quote! { #[event(name = Booked, version = 1)] struct Booked; })),
            "`name` takes a string literal"
        );
    }

    #[test]
    fn an_event_name_does_not_hold_the_separators_of_a_snapshot_format() {
        for name in ["seat;booked", "seat|booked"] {
            let input: DeriveInput = syn::parse_str(&format!("#[event(name = \"{name}\", version = 1)] struct Booked;")).unwrap();
            assert_eq!(refusal(expand(input)), "the event name must not contain `;` or `|`");
        }
    }

    #[test]
    fn the_event_version_is_a_positive_number_that_fits_i32() {
        for version in ["0", "-1"] {
            let input: DeriveInput =
                syn::parse_str(&format!("#[event(name = \"Booked\", version = {version})] struct Booked;")).unwrap();
            assert_eq!(refusal(expand(input)), "the event version must be positive");
        }
        assert_eq!(
            refusal(expand(
                parse_quote! { #[event(name = "Booked", version = 3_000_000_000)] struct Booked; }
            )),
            "number too large to fit in target type"
        );
    }

    #[test]
    fn an_enum_of_events_lists_its_formats_and_encodes_and_decodes_by_its_variants() {
        let expanded = expand_events(&parse_quote! {
            #[serde(tag = "type")]
            pub enum ConcertEvent {
                SeatBooked(SeatBooked),
                BookingCancelled(events::BookingCancelled),
            }
        })
        .unwrap();
        let expected = quote! {
            #[automatically_derived]
            impl ::cqrsx_core::domain::event::Events for ConcertEvent {
                const FORMATS: &'static [::cqrsx_core::domain::event::EventFormat<'static>] = &{
                    const LEN: usize = 0
                        + <SeatBooked as ::cqrsx_core::domain::event::Event>::FORMATS.len()
                        + <events::BookingCancelled as ::cqrsx_core::domain::event::Event>::FORMATS.len();
                    let mut all = [::cqrsx_core::domain::event::EventFormat { event_type: "", event_version: 0 }; LEN];
                    let mut at = 0;
                    {
                        let part = <SeatBooked as ::cqrsx_core::domain::event::Event>::FORMATS;
                        let mut i = 0;
                        while i < part.len() {
                            all[at] = part[i];
                            at += 1;
                            i += 1;
                        }
                    }
                    {
                        let part = <events::BookingCancelled as ::cqrsx_core::domain::event::Event>::FORMATS;
                        let mut i = 0;
                        while i < part.len() {
                            all[at] = part[i];
                            at += 1;
                            i += 1;
                        }
                    }
                    all
                };
                fn event_type(&self) -> &'static str {
                    match *self {
                        Self::SeatBooked(_) => <SeatBooked as ::cqrsx_core::domain::event::Event>::TYPE,
                        Self::BookingCancelled(_) =>
                            <events::BookingCancelled as ::cqrsx_core::domain::event::Event>::TYPE,
                    }
                }
                fn event_version(&self) -> i32 {
                    match *self {
                        Self::SeatBooked(_) => <SeatBooked as ::cqrsx_core::domain::event::Event>::VERSION,
                        Self::BookingCancelled(_) =>
                            <events::BookingCancelled as ::cqrsx_core::domain::event::Event>::VERSION,
                    }
                }
                fn encode(&self) -> ::core::result::Result<::std::string::String, ::cqrsx_core::__private::serde_json::Error> {
                    match self {
                        Self::SeatBooked(event) => ::cqrsx_core::__private::encode_payload(event),
                        Self::BookingCancelled(event) => ::cqrsx_core::__private::encode_payload(event),
                    }
                }
                fn decode(
                    format: ::cqrsx_core::domain::event::EventFormat<'_>,
                    payload: &str,
                    stored: &::cqrsx_core::domain::event::Stored<'_>,
                ) -> ::core::result::Result<Self, ::cqrsx_core::domain::event::DecodeError> {
                    if ::cqrsx_core::__private::reads(<SeatBooked as ::cqrsx_core::domain::event::Event>::FORMATS, format) {
                        return <SeatBooked as ::cqrsx_core::domain::event::Event>::decode(format, payload, stored)
                            .map(Self::SeatBooked);
                    }
                    if ::cqrsx_core::__private::reads(
                        <events::BookingCancelled as ::cqrsx_core::domain::event::Event>::FORMATS,
                        format
                    ) {
                        return <events::BookingCancelled as ::cqrsx_core::domain::event::Event>::decode(
                            format, payload, stored
                        )
                        .map(Self::BookingCancelled);
                    }
                    ::core::result::Result::Err(::cqrsx_core::domain::event::DecodeError::unknown(format))
                }
            }
            const _: () = assert!(
                ::cqrsx_core::__private::distinct(<ConcertEvent as ::cqrsx_core::domain::event::Events>::FORMATS),
                "two events of the enum are stored under one name and version"
            );
        };
        assert_eq!(expanded.to_string(), expected.to_string());
    }

    #[test]
    fn a_generic_enum_of_events_is_refused() {
        let message = "`#[derive(Events)]` goes on an enum without parameters: its stored formats are a constant";
        for input in [
            parse_quote! { enum Either<T> { One(T) } },
            parse_quote! { enum Either<'a> { One(&'a str) } },
            parse_quote! { enum Either where u8: Copy { One(u8) } },
        ] {
            assert_eq!(refusal(expand_events(&input)), message);
        }
    }

    #[test]
    fn an_enum_of_events_without_variants_matches_nothing() {
        let expanded = expand_events(&parse_quote! { enum Never {} }).unwrap();
        let expected = quote! {
            #[automatically_derived]
            impl ::cqrsx_core::domain::event::Events for Never {
                const FORMATS: &'static [::cqrsx_core::domain::event::EventFormat<'static>] = &[];
                fn event_type(&self) -> &'static str { match *self {} }
                fn event_version(&self) -> i32 { match *self {} }
                fn encode(&self) -> ::core::result::Result<::std::string::String, ::cqrsx_core::__private::serde_json::Error> {
                    match *self {}
                }
                fn decode(
                    format: ::cqrsx_core::domain::event::EventFormat<'_>,
                    _payload: &str,
                    _stored: &::cqrsx_core::domain::event::Stored<'_>,
                ) -> ::core::result::Result<Self, ::cqrsx_core::domain::event::DecodeError> {
                    ::core::result::Result::Err(::cqrsx_core::domain::event::DecodeError::unknown(format))
                }
            }
            const _: () = assert!(
                ::cqrsx_core::__private::distinct(<Never as ::cqrsx_core::domain::event::Events>::FORMATS),
                "two events of the enum are stored under one name and version"
            );
        };
        assert_eq!(expanded.to_string(), expected.to_string());
    }

    #[test]
    fn every_variant_carries_one_event_type() {
        for input in [
            parse_quote! { enum E { A(A), Cancelled } },
            parse_quote! { enum E { A(A), Cancelled { seat: String } } },
            parse_quote! { enum E { A(A), Cancelled(String, u32) } },
            parse_quote! { enum E { A(A), Cancelled() } },
        ] {
            assert_eq!(
                refusal(expand_events(&input)),
                "every variant carries one event type: `Variant(EventType)`"
            );
        }
    }

    #[test]
    fn events_go_on_an_enum() {
        for input in [
            parse_quote! { struct ConcertEvent(SeatBooked); },
            parse_quote! { union ConcertEvent { seat: u32 } },
        ] {
            assert_eq!(
                refusal(expand_events(&input)),
                "`#[derive(Events)]` goes on an enum of event types"
            );
        }
    }
}
