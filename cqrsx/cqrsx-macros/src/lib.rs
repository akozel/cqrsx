#![doc = include_str!("../README.md")]

mod aggregate;
mod attribute;
mod command;
mod event;
mod rejection;
mod task;
mod task_handler;

use proc_macro::TokenStream;
use proc_macro2::TokenStream as TokenStream2;
use quote::quote;
use syn::{DeriveInput, ItemFn, ItemImpl};

/// The name an observer reports a command by: on a struct, implements `cqrsx_core::domain::command::Command` with the
/// type's name (`CancelBooking`). On an enum of commands, every variant carrying one command type
/// (`CancelBooking(CancelBooking)`), it implements the same by delegation to the variant's type. A variant without
/// exactly one field and a union do not compile.
/// Examples: `cqrsx_core::domain::command::Command`.
#[proc_macro_derive(Command)]
pub fn derive_command(input: TokenStream) -> TokenStream {
    run(command::expand_command, input.into()).into()
}

/// An aggregate's enum of commands, every variant carrying one command type (`CancelBooking(CancelBooking)`):
/// implements `cqrsx_core::domain::command::Decide<A>` for every aggregate `A` that each variant's type decides, by
/// handing the command to that type's `decide`. The derive does not know the aggregate: `ConcertCommand:
/// Decide<Concert>` holds once every variant decides `Concert`. A variant without exactly one field does not compile,
/// nor does a variant whose type does not decide the aggregate the enum is the command of, nor a struct or a union:
/// a struct writes `Decide<A>` by hand. The enum usually derives `Command` too. Examples:
/// `cqrsx_core::domain::command::Decide`.
#[proc_macro_derive(Decide)]
pub fn derive_decide(input: TokenStream) -> TokenStream {
    run(command::expand_decide, input.into()).into()
}

/// The stored name, version and format chain of one event type: `#[event(name = "BookingCancelled", version = 1)]` on
/// the type implements `cqrsx_core::domain::event::Event` with them. Both are stored with every event of the type and
/// never change. A later version names the one before it, `previous = Type` (a path is fine), and brings it up by a
/// `From<Previous>` or a `Step<Previous>`; the type then reads every stored format of its chain. The attribute stands
/// above or below the type's `#[derive(…)]`, and the type stays as it is written.
///
/// The type requires the test of its sample, and a later version also the test of its upcast: compiled with the tests
/// only, the attribute names the functions `tests::event_sample` and `tests::event_upcast` of the type's module without
/// calling them, so the tests do not compile until they are written and their module shows them (`pub(super)`).
/// `test = path` names another test of the sample, `test = false` requires neither. The test of the sample calls
/// `cqrsx_core::testing::stored::assert_event_sample`, or `assert_event_roundtrip` for the version the code writes;
/// the test of the upcast calls `assert_event_upcast`.
///
/// Checked when the application compiles: the first version is 1; the previous version is exactly one less; the step
/// between the two is written. Does not compile: a missing key, another key, a key given twice, the attribute given
/// twice, a name that is not a string, is empty or holds `;` or `|`, a version that is not a positive `i32`, a
/// `previous` that is not a type, a `test` that is neither a path nor `false`, a type or an enum with parameters or a
/// `where` clause, an item that is not a type. Examples: `cqrsx_core::domain::event::Event`.
#[proc_macro_attribute]
pub fn event(arguments: TokenStream, item: TokenStream) -> TokenStream {
    run_on_type(event::expand_event, arguments.into(), &item.into()).into()
}

/// An aggregate's enum of events, every variant carrying one event type (`SeatBooked(SeatBooked)`): implements
/// `cqrsx_core::domain::event::Events`, whose `event_type` and `event_version` are the `Event` of the variant's type,
/// whose `FORMATS` are those of the variants in order, and which stores the JSON of the variant's struct and picks the
/// variant by the stored format. A variant without exactly one field, or whose type has no `#[event(…)]`, does
/// not compile; nor do two variants that read one name and version, or an enum with parameters or a `where` clause.
/// Other attributes of the enum (`#[serde(tag = "type")]`) stay as they are. Examples:
/// `cqrsx_core::domain::event::Event`.
#[proc_macro_derive(Events)]
pub fn derive_events(input: TokenStream) -> TokenStream {
    run(event::expand_events, input.into()).into()
}

/// The wire format of a task's payload: `#[task(name = "record_cancellation", version = 1)]` on the type
/// implements `cqrsx_core::task::Task` with them (`TYPE`, `VERSION`). A queued task keeps them, so
/// they never change. The attribute stands above or below the type's `#[derive(…)]`, and the type stays as it is
/// written. A missing key, another key, a key given twice, the attribute given twice, a type that is not a string or
/// is empty, a version that is not a positive `i32` and an item that is not a type do not compile. Examples:
/// `cqrsx_core::task::Task`.
#[proc_macro_attribute]
pub fn task(arguments: TokenStream, item: TokenStream) -> TokenStream {
    run_on_type(task::expand_task, arguments.into(), &item.into()).into()
}

/// A business refusal as the API and the activity feed report it, on an enum of rejections: implements
/// `cqrsx_core::domain::rejection::Rejection`. The code of a variant is its name in snake case (`SeatTaken` → `seat_taken`),
/// or what `#[rejection(code = "…")]` on the variant gives; its parameters are its named fields as a JSON object, a unit
/// variant's are `{}`. A tuple variant, the attribute on the enum, another key, an empty code and two variants with
/// one code do not compile. Examples: `cqrsx_core::domain::rejection::Rejection`.
#[proc_macro_derive(Rejection, attributes(rejection))]
pub fn derive_rejection(input: TokenStream) -> TokenStream {
    run(rejection::expand_rejection, input.into()).into()
}

/// The stored name of an aggregate, the version of its state, and the test of the sample of its snapshot, which the
/// aggregate requires: `#[aggregate(name = "Concert", version = 2)]` on `impl Aggregate for Concert` writes
/// `const TYPE: &'static str = "Concert";` and `const STATE_VERSION: i32 = 2;` into the `impl`. The name is stored with
/// the aggregate's events and snapshots and never changes; it is not taken from the type, whose name a refactoring may
/// change. The tests of the crate do not compile until the module of the aggregate has the function
/// `tests::snapshot_sample`, a `pub(super)` function of its `mod tests`: the test written by hand that calls
/// `cqrsx_core::testing::stored::assert_snapshot_sample`. `test = path` names another function, e.g.
/// `#[aggregate(name = "Concert", version = 2, test = tests::concert_snapshot)]`. The attribute names the test and does
/// not call it: what the test checks is its own.
///
/// Does not compile: a missing `name` or `version`, another key, a key given twice, the attribute given twice, a name
/// that is not a string or is empty, a version that is not a positive `i32`, a `test` that is not a path, `TYPE` or
/// `STATE_VERSION` written in the `impl` as well, an `impl` without a trait, an item that is not an `impl`. Examples:
/// `cqrsx_core::testing::stored::assert_snapshot_sample`.
#[proc_macro_attribute]
pub fn aggregate(arguments: TokenStream, item: TokenStream) -> TokenStream {
    run_on_impl(aggregate::expand_aggregate, arguments.into(), &item.into()).into()
}

/// A task handler written as a function: `#[task_handler] async fn issue_refund(task: IssueRefund, ctx: &TaskContext,
/// mail: &Mailer) -> TaskResult`, or, for a task that runs a command, `#[task_handler] async fn record_ticket(task:
/// RecordTicket, command: TaskCommand) -> TaskResult`. The function becomes a value of its name (a unit struct) that
/// implements `cqrsx_core::worker::TaskHandler<IssueRefund>`, registered as `.handler(issue_refund)`; the function itself is
/// its method `call`, for a test to call with its task, its command, a context and its dependencies. The first
/// parameter is the task, by value; `TaskCommand`, by value, is the one command of the task (one at most), and
/// `&TaskContext` is the attempt's context, each wherever it stands; every other `&D` is a dependency, taken from the
/// context by its type and listed in `TaskHandler::DEPENDENCIES`, so the assembly refuses a handler whose dependency
/// nobody provided. A function that is not `async`, generic, a method, without a task, with a task by reference, a
/// command by reference or given twice, a dependency by value or without a result, and arguments to the attribute, do
/// not compile. Examples: `cqrsx_core::worker::TaskHandler`.
#[proc_macro_attribute]
pub fn task_handler(attribute: TokenStream, item: TokenStream) -> TokenStream {
    run_attribute(task_handler::expand_task_handler, &attribute.into(), item.into()).into()
}

/// Parses the function an attribute is on and expands it with the attribute's arguments; a function that does not
/// parse and a refused expansion become a `compile_error!` at their place.
fn run_attribute(
    expand: fn(&TokenStream2, &ItemFn) -> syn::Result<TokenStream2>,
    attribute: &TokenStream2,
    item: TokenStream2,
) -> TokenStream2 {
    syn::parse2(item)
        .and_then(|function| expand(attribute, &function))
        .unwrap_or_else(syn::Error::into_compile_error)
}

/// Parses the type an attribute is on and expands it with the attribute's arguments, next to the type as it is
/// written. The type stays whatever the expansion says: a refused expansion is its `compile_error!` and not also every
/// use of a type that is gone. An item that is not a type stays as well, next to its `compile_error!`.
fn run_on_type(
    expand: fn(TokenStream2, &DeriveInput) -> syn::Result<TokenStream2>,
    arguments: TokenStream2,
    item: &TokenStream2,
) -> TokenStream2 {
    let implementation = syn::parse2(item.clone())
        .and_then(|input| expand(arguments, &input))
        .unwrap_or_else(syn::Error::into_compile_error);
    quote! { #item #implementation }
}

/// Parses the `impl` an attribute is on and expands it with the attribute's arguments: the expansion holds the
/// `impl`. A refused expansion and an item that is not an `impl` keep the item as it is written, next to its
/// `compile_error!`, so that the error is the attribute's and not also every use of a missing `impl`.
fn run_on_impl(
    expand: fn(TokenStream2, ItemImpl) -> syn::Result<TokenStream2>,
    arguments: TokenStream2,
    item: &TokenStream2,
) -> TokenStream2 {
    match syn::parse2(item.clone()).and_then(|implementation| expand(arguments, implementation)) {
        Ok(expanded) => expanded,
        Err(error) => {
            let error = error.into_compile_error();
            quote! { #item #error }
        }
    }
}

/// Parses a derive input and expands it; an input that does not parse and a refused expansion become a
/// `compile_error!` at their place.
fn run(expand: fn(&DeriveInput) -> syn::Result<TokenStream2>, input: TokenStream2) -> TokenStream2 {
    syn::parse2(input)
        .and_then(|input| expand(&input))
        .unwrap_or_else(syn::Error::into_compile_error)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn named(input: &DeriveInput) -> syn::Result<TokenStream2> {
        let ident = &input.ident;
        Ok(quote! { const _: &str = stringify!(#ident); })
    }

    fn refused(input: &DeriveInput) -> syn::Result<TokenStream2> {
        Err(syn::Error::new_spanned(&input.ident, "refused"))
    }

    #[test]
    fn run_expands_a_parsed_input() {
        assert_eq!(
            run(named, quote! { struct Seat; }).to_string(),
            quote! { const _: &str = stringify!(Seat); }.to_string()
        );
    }

    fn named_function(attribute: &TokenStream2, function: &ItemFn) -> syn::Result<TokenStream2> {
        let ident = &function.sig.ident;
        Ok(quote! { const _: &str = stringify!(#ident #attribute); })
    }

    fn refused_function(_: &TokenStream2, function: &ItemFn) -> syn::Result<TokenStream2> {
        Err(syn::Error::new_spanned(&function.sig.ident, "refused"))
    }

    #[test]
    fn run_attribute_expands_a_parsed_function_and_reports_an_error_as_compile_error() {
        assert_eq!(
            run_attribute(named_function, &quote! { x }, quote! { async fn seat() {} }).to_string(),
            quote! { const _: &str = stringify!(seat x); }.to_string()
        );
        assert_eq!(
            run_attribute(refused_function, &TokenStream2::new(), quote! { fn seat() {} }).to_string(),
            quote! { ::core::compile_error! { "refused" } }.to_string()
        );
        let unparsable = run_attribute(named_function, &TokenStream2::new(), quote! { struct Seat; }).to_string();
        assert!(unparsable.starts_with(":: core :: compile_error !"), "{unparsable}");
    }

    fn named_type(arguments: TokenStream2, input: &DeriveInput) -> syn::Result<TokenStream2> {
        let ident = &input.ident;
        let arguments = arguments.into_iter();
        Ok(quote! { const _: &str = stringify!(#ident #(#arguments)*); })
    }

    fn refused_type(_: TokenStream2, input: &DeriveInput) -> syn::Result<TokenStream2> {
        Err(syn::Error::new_spanned(&input.ident, "refused"))
    }

    #[test]
    fn run_on_type_keeps_the_type_as_written_next_to_its_expansion_or_its_error() {
        let seat = quote! { #[derive(Clone)] struct Seat { row: u8 } };
        assert_eq!(
            run_on_type(named_type, quote! { x }, &seat).to_string(),
            quote! { #seat const _: &str = stringify!(Seat x); }.to_string()
        );
        assert_eq!(
            run_on_type(refused_type, TokenStream2::new(), &seat).to_string(),
            quote! { #seat ::core::compile_error! { "refused" } }.to_string()
        );
        let unparsable = run_on_type(named_type, TokenStream2::new(), &quote! { fn seat() {} }).to_string();
        assert!(
            unparsable.starts_with("fn seat () { } :: core :: compile_error !"),
            "{unparsable}"
        );
    }

    fn named_impl(arguments: TokenStream2, implementation: ItemImpl) -> syn::Result<TokenStream2> {
        let written = quote! { #implementation };
        let ty = implementation.self_ty;
        let arguments = arguments.into_iter();
        Ok(quote! { #written const _: &str = stringify!(#ty #(#arguments)*); })
    }

    fn refused_impl(_: TokenStream2, implementation: ItemImpl) -> syn::Result<TokenStream2> {
        Err(syn::Error::new_spanned(implementation.self_ty, "refused"))
    }

    #[test]
    fn run_on_impl_expands_a_parsed_impl_and_keeps_a_refused_item_as_written() {
        let concert = quote! { impl Aggregate for Concert { const TYPE: &'static str = "Concert"; } };
        assert_eq!(
            run_on_impl(named_impl, quote! { x }, &concert).to_string(),
            quote! { #concert const _: &str = stringify!(Concert x); }.to_string()
        );
        assert_eq!(
            run_on_impl(refused_impl, TokenStream2::new(), &concert).to_string(),
            quote! { #concert ::core::compile_error! { "refused" } }.to_string()
        );
        let unparsable = run_on_impl(named_impl, TokenStream2::new(), &quote! { struct Concert; }).to_string();
        assert!(
            unparsable.starts_with("struct Concert ; :: core :: compile_error !"),
            "{unparsable}"
        );
    }

    #[test]
    fn run_reports_an_unparsable_input_and_an_expansion_error_as_compile_errors() {
        assert_eq!(
            run(refused, quote! { struct Seat; }).to_string(),
            quote! { ::core::compile_error! { "refused" } }.to_string()
        );
        let unparsable = run(named, quote! { fn seat() {} }).to_string();
        assert!(unparsable.starts_with(":: core :: compile_error !"), "{unparsable}");
    }
}
