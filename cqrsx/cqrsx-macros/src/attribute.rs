//! The `key = value` arguments of the attributes (`#[event(name = "…", version = 1)]`, `#[rejection(code = "…")]`): a
//! value is a literal or a type.
use proc_macro2::{Span, TokenStream};
use quote::quote;
use syn::{
    Attribute, Error, Lit, LitBool, LitInt, LitStr, Path, Type,
    meta::{ParseNestedMeta, parser},
    parse::Parser,
    spanned::Spanned,
};

/// The value of a key: a literal, or a type when no literal reads.
enum Value {
    Literal(Lit),
    Type(Box<Type>),
}

impl Value {
    fn span(&self) -> Span {
        match self {
            Self::Literal(literal) => literal.span(),
            Self::Type(ty) => ty.span(),
        }
    }
}

/// The `key = value` pairs of an attribute `#[name(…)]`, in their order.
pub(crate) struct Pairs {
    pairs: Vec<(String, Value)>,
}

impl Pairs {
    /// Reads the arguments of the attribute macro `#[name(…)]`. A key outside `keys`, a key given twice and a value
    /// that is neither a literal nor a type are errors at their place.
    pub(crate) fn parse_arguments(arguments: TokenStream, name: &str, keys: &[&str]) -> syn::Result<Self> {
        let mut found = Self { pairs: Vec::new() };
        parser(|meta| found.read(&meta, name, keys)).parse2(arguments)?;
        Ok(found)
    }

    /// Reads the `#[name(…)]` attributes of `attributes`, which a derive leaves on its item; the refusals are those of
    /// [`parse_arguments`](Self::parse_arguments).
    pub(crate) fn parse(attributes: &[Attribute], name: &str, keys: &[&str]) -> syn::Result<Self> {
        let mut found = Self { pairs: Vec::new() };
        for attribute in attributes.iter().filter(|attribute| attribute.path().is_ident(name)) {
            attribute.parse_nested_meta(|meta| found.read(&meta, name, keys))?;
        }
        Ok(found)
    }

    /// Reads one `key = value` of `#[name(…)]`.
    fn read(&mut self, meta: &ParseNestedMeta<'_>, name: &str, keys: &[&str]) -> syn::Result<()> {
        let key = meta.path.get_ident().map(ToString::to_string).unwrap_or_default();
        if !keys.contains(&key.as_str()) {
            let expected: Vec<String> = keys.iter().map(|key| format!("`{key}`")).collect();
            return Err(meta.error(format!("unknown key in `#[{name}]`: expected {}", expected.join(" or "))));
        }
        if self.pairs.iter().any(|(given, _)| *given == key) {
            return Err(meta.error(format!("`{key}` is given twice")));
        }
        let input = meta.value()?;
        let value = if input.fork().parse::<Lit>().is_ok() {
            Value::Literal(input.parse()?)
        } else {
            Value::Type(Box::new(input.parse()?))
        };
        self.pairs.push((key, value));
        Ok(())
    }

    fn get(&self, key: &str) -> Option<&Value> {
        self.pairs.iter().find(|(given, _)| given == key).map(|(_, value)| value)
    }

    /// The string literal of `key`, `None` when the key is not given.
    pub(crate) fn string(&self, key: &str) -> syn::Result<Option<LitStr>> {
        match self.get(key) {
            None => Ok(None),
            Some(Value::Literal(Lit::Str(value))) => Ok(Some(value.clone())),
            Some(other) => Err(Error::new(other.span(), format!("`{key}` takes a string literal"))),
        }
    }

    /// The integer literal of `key`, `None` when the key is not given.
    pub(crate) fn integer(&self, key: &str) -> syn::Result<Option<LitInt>> {
        match self.get(key) {
            None => Ok(None),
            Some(Value::Literal(Lit::Int(value))) => Ok(Some(value.clone())),
            Some(other) => Err(Error::new(other.span(), format!("`{key}` takes an integer literal"))),
        }
    }

    /// The type of `key`, `None` when the key is not given.
    pub(crate) fn type_of(&self, key: &str) -> syn::Result<Option<Type>> {
        match self.get(key) {
            None => Ok(None),
            Some(Value::Type(ty)) => Ok(Some((**ty).clone())),
            Some(other) => Err(Error::new(other.span(), format!("`{key}` takes a type"))),
        }
    }

    /// The test an attribute requires, the function its `test` names: `default` when the key is not given, the path
    /// of `test = path`, and none for `test = false` where `Off::Allowed`. Any other value is refused.
    pub(crate) fn test(&self, default: Path, off: Off) -> syn::Result<Option<Path>> {
        let refused = |span: Span| match off {
            Off::Allowed => Error::new(span, "`test` takes the path of a function or `false`"),
            Off::Refused => Error::new(span, "`test` takes the path of a function"),
        };
        match self.get("test") {
            None => Ok(Some(default)),
            Some(Value::Type(ty)) => match &**ty {
                Type::Path(path) if path.qself.is_none() => Ok(Some(path.path.clone())),
                other => Err(refused(other.span())),
            },
            Some(Value::Literal(Lit::Bool(LitBool { value: false, .. }))) if matches!(off, Off::Allowed) => Ok(None),
            Some(other) => Err(refused(other.span())),
        }
    }
}

/// Names the test an attribute requires without calling it, compiled with the tests only: a test that is not written,
/// or that its module does not show (a function of `mod tests` without `pub(super)`), does not compile. Nothing for
/// `test = false`.
pub(crate) fn required_test(test: Option<&Path>) -> TokenStream {
    let Some(test) = test else {
        return TokenStream::new();
    };
    quote! {
        #[cfg(test)]
        const _: () = {
            let _ = #test;
        };
    }
}

/// Whether an attribute lets its required test be turned off by `test = false`.
#[derive(Clone, Copy)]
pub(crate) enum Off {
    Allowed,
    Refused,
}

/// `value`, refused with `message` when it is empty.
pub(crate) fn not_empty(value: LitStr, message: &str) -> syn::Result<LitStr> {
    if value.value().is_empty() {
        return Err(Error::new(value.span(), message));
    }
    Ok(value)
}

/// The value of the key `key` of `#[name(…)]`, refused at the attribute when the key is not given.
pub(crate) fn required<T>(value: Option<T>, name: &str, key: &str) -> syn::Result<T> {
    value.ok_or_else(|| Error::new(Span::call_site(), format!("`#[{name}]` needs `{key}`")))
}

/// Refuses a second `#[name(…)]` on the type of `attributes`: the attribute is the whole description of its type.
pub(crate) fn once(attributes: &[Attribute], name: &str) -> syn::Result<()> {
    match attributes.iter().find(|attribute| attribute.path().is_ident(name)) {
        Some(second) => Err(Error::new_spanned(second, format!("`#[{name}]` is given twice"))),
        None => Ok(()),
    }
}

/// A type written with its `#[name(…)]`, taken apart as the compiler hands it to the attribute macro: the arguments
/// of the first such attribute, and the type without it. A test writes its type as an application does.
#[cfg(test)]
pub(crate) fn apart(mut input: syn::DeriveInput, name: &str) -> (TokenStream, syn::DeriveInput) {
    let at = input.attrs.iter().position(|attribute| attribute.path().is_ident(name));
    let arguments = match at.map(|at| input.attrs.remove(at).meta) {
        Some(syn::Meta::List(list)) => list.tokens,
        _ => TokenStream::new(),
    };
    (arguments, input)
}

#[cfg(test)]
mod tests {
    use super::*;
    use quote::quote;
    use syn::{DeriveInput, parse_quote};

    fn pairs(arguments: TokenStream) -> syn::Result<Pairs> {
        Pairs::parse_arguments(arguments, "event", &["name", "version"])
    }

    #[test]
    fn pairs_are_the_arguments_of_their_attribute() {
        let found = pairs(quote! { name = "Booked", version = 2 }).unwrap();
        assert_eq!(
            found.string("name").unwrap().map(|name| name.value()),
            Some("Booked".to_owned())
        );
        assert_eq!(
            found.integer("version").unwrap().map(|v| v.base10_digits().to_owned()),
            Some("2".to_owned())
        );
        assert_eq!(
            found.string("version").err().map(|error| error.to_string()),
            Some("`version` takes a string literal".to_owned())
        );
        assert_eq!(
            found.integer("name").err().map(|error| error.to_string()),
            Some("`name` takes an integer literal".to_owned())
        );
        let none = pairs(TokenStream::new()).unwrap();
        assert!(none.string("name").unwrap().is_none());
        assert!(none.integer("version").unwrap().is_none());
    }

    #[test]
    fn pairs_gather_the_keys_of_every_attribute_of_their_name_on_an_item() {
        let pairs = |input: &DeriveInput| Pairs::parse(&input.attrs, "rejection", &["code", "version"]);
        let found = pairs(&parse_quote! {
            #[serde(rename = "x")]
            #[rejection(code = "seat_taken")]
            #[rejection(version = 2)]
            struct SeatTaken;
        })
        .unwrap();
        assert_eq!(
            found.string("code").unwrap().map(|code| code.value()),
            Some("seat_taken".to_owned())
        );
        assert_eq!(
            found.integer("version").unwrap().map(|v| v.base10_digits().to_owned()),
            Some("2".to_owned())
        );
        let none = pairs(&parse_quote! { #[serde(rename = "x")] struct SeatTaken; }).unwrap();
        assert!(none.string("code").unwrap().is_none());
        let error = |input: DeriveInput| pairs(&input).err().map(|error| error.to_string());
        assert_eq!(
            error(parse_quote! { #[rejection(code = "a")] #[rejection(code = "b")] struct SeatTaken; }),
            Some("`code` is given twice".to_owned())
        );
        assert_eq!(
            error(parse_quote! { #[rejection(title = "a")] struct SeatTaken; }),
            Some("unknown key in `#[rejection]`: expected `code` or `version`".to_owned())
        );
        assert!(error(parse_quote! { #[rejection] struct SeatTaken; }).is_some());
    }

    #[test]
    fn pairs_refuse_unknown_keys_repeated_keys_and_values_that_are_not_literals() {
        let error = |arguments: TokenStream| pairs(arguments).err().map(|error| error.to_string());
        assert_eq!(
            error(quote! { title = "Booked" }),
            Some("unknown key in `#[event]`: expected `name` or `version`".to_owned())
        );
        assert_eq!(
            error(quote! { name = "A", name = "B" }),
            Some("`name` is given twice".to_owned())
        );
        assert_eq!(
            error(quote! { crate::name = "A" }),
            Some("unknown key in `#[event]`: expected `name` or `version`".to_owned())
        );
        assert!(error(quote! { name = BOOKED }).is_none());
        assert_eq!(
            error(quote! { name = ? }),
            Some(
                "expected one of: `for`, parentheses, `fn`, `unsafe`, `extern`, identifier, `::`, `<`, `dyn`, square brackets, \
                 `*`, `&`, `!`, `impl`, `_`, lifetime"
                    .to_owned()
            )
        );
        assert!(error(quote! { name }).is_some());
    }

    #[test]
    fn a_value_is_a_literal_or_a_type() {
        let pairs = |arguments: TokenStream| Pairs::parse_arguments(arguments, "event", &["name", "previous"]);
        let found = pairs(quote! { previous = SeatBookedV1 }).unwrap();
        assert_eq!(
            found.type_of("previous").unwrap().map(|ty| quote!(#ty).to_string()),
            Some("SeatBookedV1".to_owned())
        );
        let found = pairs(quote! { previous = events::v1::SeatBookedV1 }).unwrap();
        assert_eq!(
            found.type_of("previous").unwrap().map(|ty| quote!(#ty).to_string()),
            Some("events :: v1 :: SeatBookedV1".to_owned())
        );
        assert!(found.type_of("name").unwrap().is_none());
        let found = pairs(quote! { previous = "SeatBookedV1", name = SeatBooked }).unwrap();
        assert_eq!(
            found.type_of("previous").err().map(|error| error.to_string()),
            Some("`previous` takes a type".to_owned())
        );
        assert_eq!(
            found.string("name").err().map(|error| error.to_string()),
            Some("`name` takes a string literal".to_owned())
        );
    }

    #[test]
    fn an_empty_value_is_refused_with_its_message() {
        assert_eq!(not_empty(parse_quote!("A"), "empty").unwrap().value(), "A");
        assert_eq!(
            not_empty(parse_quote!(""), "empty").err().map(|error| error.to_string()),
            Some("empty".to_owned())
        );
    }

    #[test]
    fn a_key_that_is_not_given_is_refused_by_the_name_of_its_attribute() {
        assert_eq!(required(Some(1), "event", "version").unwrap(), 1);
        assert_eq!(
            required(None::<i32>, "event", "version").err().map(|error| error.to_string()),
            Some("`#[event]` needs `version`".to_owned())
        );
    }

    #[test]
    fn a_second_attribute_of_the_name_is_refused() {
        let once = |input: &DeriveInput| once(&input.attrs, "event").err().map(|error| error.to_string());
        assert_eq!(
            once(&parse_quote! { #[derive(Clone)] #[serde(tag = "type")] struct Booked; }),
            None
        );
        assert_eq!(
            once(&parse_quote! { #[derive(Clone)] #[event(name = "Booked", version = 2)] struct Booked; }),
            Some("`#[event]` is given twice".to_owned())
        );
    }
}
