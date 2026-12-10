//! The procedural macros of `laravel-kafka-rs`. Use them through the `laravel_kafka` crate.

use proc_macro::TokenStream;
use proc_macro2::TokenStream as TokenStream2;
use quote::{quote, quote_spanned};
use syn::parse::Parser;
use syn::punctuated::Punctuated;
use syn::spanned::Spanned;
use syn::{Expr, ImplItem, ImplItemFn, Item, ItemFn, ItemImpl, Lit, LitStr, Meta, Token, Type};

const OPTIONS: &str = "`name`, `topics`, `connection`, `group`, `retries`, `backoff`, `dlq`, \
     `skip_failed_messages`, `queued`, `queue` or `queue_connection`";

/// Declares a named Kafka consumer. See `laravel_kafka::consumer`.
#[proc_macro_attribute]
pub fn consumer(args: TokenStream, input: TokenStream) -> TokenStream {
    expand(args.into(), input.into())
        .unwrap_or_else(syn::Error::into_compile_error)
        .into()
}

struct Options {
    name: Option<LitStr>,
    setters: Vec<TokenStream2>,
}

/// The options of earlier versions, with what replaces them.
fn removed(key: &str) -> Option<&'static str> {
    Some(match key {
        "group_id" => "`group_id` was renamed to `group`",
        "manual_commit" => {
            "`manual_commit` was removed: call `with_manual_commit()` from a `configure` function of a consumer struct"
        }
        "commit" => "`commit` was removed: offsets are committed in the background in auto commit mode",
        "stop_on_failure" => {
            "`stop_on_failure` was removed: consumers stop on failed messages by default, use `skip_failed_messages` to skip them"
        }
        _ => return None,
    })
}

fn parse_options(args: TokenStream2) -> syn::Result<Options> {
    let mut name = None;
    let mut setters = Vec::new();
    let mut given = Vec::new();

    for option in Punctuated::<Meta, Token![,]>::parse_terminated.parse2(args)? {
        let key = option.path().get_ident().map(ToString::to_string).unwrap_or_default();
        let span = option.path().span();

        if given.contains(&key) {
            return Err(syn::Error::new(span, format!("`{key}` is given twice")));
        }
        given.push(key.clone());

        if let Some(message) = removed(&key) {
            return Err(syn::Error::new(span, message));
        }

        match (key.as_str(), option) {
            ("name", Meta::NameValue(option)) => name = Some(string(&option.value, "name")?),
            ("topics", Meta::NameValue(option)) => {
                let Expr::Array(topics) = &option.value else {
                    return Err(syn::Error::new_spanned(
                        &option.value,
                        "`topics` takes a list of topics, as in `topics = [\"orders\"]`",
                    ));
                };
                let topics = topics
                    .elems
                    .iter()
                    .map(|topic| string(topic, "topics"))
                    .collect::<syn::Result<Vec<_>>>()?;
                setters.push(quote_spanned!(span=> .topics([#(#topics),*])));
            }
            ("connection", Meta::NameValue(option)) => {
                let connection = string(&option.value, "connection")?;
                setters.push(quote_spanned!(span=> .connection(#connection)));
            }
            ("group", Meta::NameValue(option)) => {
                let group = string(&option.value, "group")?;
                setters.push(quote_spanned!(span=> .group(#group)));
            }
            ("dlq", Meta::Path(_)) => setters.push(quote_spanned!(span=> .dlq())),
            ("dlq", Meta::NameValue(option)) => {
                let topic = string(&option.value, "dlq")?;
                setters.push(quote_spanned!(span=> .dlq_topic(#topic)));
            }
            ("retries", Meta::NameValue(option)) => {
                let value = option.value;
                setters.push(quote_spanned!(span=> .retries(#value)));
            }
            ("backoff", Meta::NameValue(option)) => {
                let value = option.value;
                setters.push(quote_spanned!(span=> .backoff({
                    #[allow(unused_imports)]
                    use ::laravel::time::ToSpan as _;
                    #value
                })));
            }
            ("skip_failed_messages", Meta::Path(_)) => setters.push(quote_spanned!(span=> .skip_failed_messages())),
            ("queued", Meta::Path(_)) => setters.push(quote_spanned!(span=> .queued())),
            ("queue_connection", Meta::NameValue(option)) => {
                let connection = string(&option.value, "queue_connection")?;
                setters.push(quote_spanned!(span=> .queue_connection(#connection)));
            }
            ("queue", Meta::NameValue(option)) => {
                let queue = string(&option.value, "queue")?;
                setters.push(quote_spanned!(span=> .queue(#queue)));
            }
            (_, option) => {
                return Err(syn::Error::new_spanned(
                    option,
                    format!("unknown consumer option: expected {OPTIONS}"),
                ));
            }
        }
    }

    for option in ["queue_connection", "queue"] {
        if given.iter().any(|given| given == option) && !given.iter().any(|given| given == "queued") {
            return Err(syn::Error::new(
                proc_macro2::Span::call_site(),
                format!(
                    "`{option}` applies to queued consumers: add `queued`, as in `#[consumer(queued, {option} = \"..\")]`"
                ),
            ));
        }
    }

    Ok(Options { name, setters })
}

fn string(expr: &Expr, option: &str) -> syn::Result<LitStr> {
    match expr {
        Expr::Lit(syn::ExprLit {
            lit: Lit::Str(value), ..
        }) => Ok(value.clone()),
        expr => Err(syn::Error::new_spanned(
            expr,
            format!("`{option}` takes a string literal"),
        )),
    }
}

fn expand(args: TokenStream2, input: TokenStream2) -> syn::Result<TokenStream2> {
    let options = parse_options(args)?;

    match syn::parse2::<Item>(input)? {
        Item::Fn(function) => expand_function(options, function),
        Item::Impl(implementation) => expand_impl(options, implementation),
        item => Err(syn::Error::new_spanned(
            item,
            "`#[consumer]` goes on an async function, or on the `impl` block of a unit struct",
        )),
    }
}

fn registration(path: TokenStream2, register: TokenStream2) -> TokenStream2 {
    quote! {
        ::laravel_kafka::__private::inventory::submit! {
            ::laravel_kafka::__private::__ConsumerRegistration {
                crate_name: ::core::env!("CARGO_CRATE_NAME"),
                path: || #path,
                register: |__laravel_kafka_consumers| { #register },
            }
        }
    }
}

fn expand_function(options: Options, function: ItemFn) -> syn::Result<TokenStream2> {
    let signature = &function.sig;

    if signature.asyncness.is_none() {
        return Err(syn::Error::new_spanned(
            signature.fn_token,
            "a consumer must be an `async fn`",
        ));
    }
    if signature.inputs.is_empty() {
        return Err(syn::Error::new_spanned(
            signature,
            "a consumer takes a `ConsumerMessage` as its first argument",
        ));
    }
    if !signature.generics.params.is_empty() {
        return Err(syn::Error::new_spanned(
            &signature.generics,
            "a consumer can't be generic",
        ));
    }

    let ident = &signature.ident;
    let name = options
        .name
        .unwrap_or_else(|| LitStr::new(&ident.to_string(), ident.span()));
    let setters = options.setters;

    let registration = registration(
        quote!(::core::any::type_name_of_val(&#ident)),
        quote! {
            __laravel_kafka_consumers.add(
                #name,
                #ident,
                ::laravel_kafka::ConsumerOptions::new() #(#setters)*,
            );
        },
    );

    Ok(quote! {
        #function
        #registration
    })
}

fn expand_impl(options: Options, implementation: ItemImpl) -> syn::Result<TokenStream2> {
    if let Some((_, path, _)) = &implementation.trait_ {
        return Err(syn::Error::new_spanned(
            path,
            "`#[consumer]` goes on the inherent `impl` block of a unit struct, not on a trait implementation",
        ));
    }
    if !implementation.generics.params.is_empty() {
        return Err(syn::Error::new_spanned(
            &implementation.generics,
            "a consumer can't be generic",
        ));
    }

    let ty = &implementation.self_ty;
    let Type::Path(path) = &**ty else {
        return Err(syn::Error::new_spanned(
            ty,
            "`#[consumer]` goes on the `impl` block of a unit struct",
        ));
    };
    let ident = &path.path.segments.last().expect("a type path has a segment").ident;

    let handle = function(&implementation, "handle")?.ok_or_else(|| {
        syn::Error::new(
            implementation.impl_token.span,
            "a consumer impl needs an `async fn handle(message: ConsumerMessage, ..)`",
        )
    })?;
    require_async(handle)?;

    let mut methods = vec![quote_spanned! {handle.sig.ident.span()=>
        async fn handle(
            &self,
            message: ::laravel_kafka::ConsumerMessage,
            consumer: ::laravel_kafka::Consumer,
        ) -> ::laravel_kafka::HandlerResult {
            ::laravel_kafka::HandlerFn::call(&<#ty>::handle, message, consumer).await
        }
    }];

    if let Some(failed) = function(&implementation, "failed")? {
        require_async(failed)?;
        methods.push(quote_spanned! {failed.sig.ident.span()=>
            async fn failed(
                &self,
                message: &::laravel_kafka::ConsumerMessage,
                error: &::laravel_kafka::HandlerError,
            ) -> ::laravel_kafka::HandlerResult {
                ::laravel_kafka::HandlerOutput::into_handler_result(<#ty>::failed(message, error).await)
            }
        });
    }

    let mut setters = options.setters;

    if let Some(configure) = function(&implementation, "configure")? {
        if configure.sig.asyncness.is_some() {
            return Err(syn::Error::new_spanned(
                configure.sig.asyncness,
                "`configure` isn't async: it receives the consumer builder and returns it",
            ));
        }
        setters.push(quote_spanned! {configure.sig.ident.span()=> .configure(<#ty>::configure)});
    }

    if let Some(dlq_key) = function(&implementation, "dlq_key")? {
        return Err(syn::Error::new_spanned(
            &dlq_key.sig.ident,
            "`dlq_key` was removed: messages sent to the dead letter queue keep their key",
        ));
    }

    let name = options
        .name
        .unwrap_or_else(|| LitStr::new(&snake_case(&ident.to_string()), ident.span()));

    let registration = registration(
        quote!(::core::any::type_name::<#ty>()),
        quote! {
            __laravel_kafka_consumers.add_handler(
                #name,
                #path,
                ::laravel_kafka::ConsumerOptions::new() #(#setters)*,
            );
        },
    );

    Ok(quote! {
        #implementation

        #[::laravel_kafka::async_trait]
        impl ::laravel_kafka::Handler for #ty {
            #(#methods)*
        }

        #registration
    })
}

fn function<'a>(implementation: &'a ItemImpl, name: &str) -> syn::Result<Option<&'a ImplItemFn>> {
    for item in &implementation.items {
        if let ImplItem::Fn(function) = item
            && function.sig.ident == name
        {
            if let Some(receiver) = function.sig.receiver() {
                return Err(syn::Error::new_spanned(
                    receiver,
                    format!("`{name}` takes no `self`: the consumer is a unit struct"),
                ));
            }
            return Ok(Some(function));
        }
    }

    Ok(None)
}

fn require_async(function: &ImplItemFn) -> syn::Result<()> {
    match function.sig.asyncness {
        Some(_) => Ok(()),
        None => Err(syn::Error::new(
            function.sig.fn_token.span,
            format!("`{}` must be an `async fn`", function.sig.ident),
        )),
    }
}

fn snake_case(name: &str) -> String {
    let mut snake = String::new();

    for (index, character) in name.char_indices() {
        if character.is_uppercase() {
            if index > 0 {
                snake.push('_');
            }
            snake.extend(character.to_lowercase());
        } else {
            snake.push(character);
        }
    }

    snake
}
