//! The expansions, over `proc_macro2` so they can be tested without a compiler.

use proc_macro2::{Span, TokenStream};
use quote::quote;
use syn::{
    Attribute, Data, DeriveInput, Error, Expr, ExprLit, FnArg, Ident, ImplItem, ImplItemFn,
    ItemImpl, Lit, LitInt, LitStr, Meta, Path, Result, Token, Type, parse::Parser,
    punctuated::Punctuated, spanned::Spanned,
};

/// `name = value` pairs from an attribute's arguments.
fn pairs(args: TokenStream) -> Result<Vec<(Ident, Expr)>> {
    let parsed = Punctuated::<Meta, Token![,]>::parse_terminated.parse2(args)?;
    let mut pairs = Vec::new();
    for meta in parsed {
        let Meta::NameValue(pair) = meta else {
            return Err(Error::new(meta.span(), "expected `name = value`"));
        };
        let Some(name) = pair.path.get_ident() else {
            return Err(Error::new(pair.path.span(), "expected a name"));
        };
        pairs.push((name.clone(), pair.value));
    }
    Ok(pairs)
}

/// The `name = value` pairs of every `#[outer(...)]` attribute.
fn attr_pairs(attrs: &[Attribute], outer: &str) -> Result<Vec<(Ident, Expr)>> {
    let mut all = Vec::new();
    for attr in attrs.iter().filter(|a| a.path().is_ident(outer)) {
        let Meta::List(list) = &attr.meta else {
            return Err(Error::new(attr.span(), format!("expected #[{outer}(name = value, ...)]")));
        };
        all.extend(pairs(list.tokens.clone())?);
    }
    Ok(all)
}

fn unknown(name: &Ident, allowed: &str) -> Error {
    Error::new(name.span(), format!("unknown argument `{name}` (expected {allowed})"))
}

fn as_str(expr: &Expr) -> Result<LitStr> {
    match expr {
        Expr::Lit(ExprLit { lit: Lit::Str(s), .. }) => Ok(s.clone()),
        other => Err(Error::new(other.span(), "expected a string literal")),
    }
}

fn as_int(expr: &Expr) -> Result<LitInt> {
    match expr {
        Expr::Lit(ExprLit { lit: Lit::Int(n), .. }) => Ok(n.clone()),
        other => Err(Error::new(other.span(), "expected an integer literal")),
    }
}

fn as_type(expr: &Expr) -> Result<Type> {
    syn::parse2(quote!(#expr)).map_err(|_| Error::new(expr.span(), "expected a type"))
}

fn as_path(expr: &Expr) -> Result<Path> {
    match expr {
        Expr::Path(path) => Ok(path.path.clone()),
        other => Err(Error::new(other.span(), "expected a function name")),
    }
}

// ---------------------------------------------------------------------------------------------
// #[derive(Event)]
// ---------------------------------------------------------------------------------------------

/// `impl Event`: `kind()` is the variant's name (or the struct's), unless a variant says
/// `#[event(kind = "...")]`; `rev()` is `#[event(rev = N)]` on the type, default 1.
pub fn derive_event(input: TokenStream) -> Result<TokenStream> {
    let input: DeriveInput = syn::parse2(input)?;
    let mut rev = None;
    for (name, value) in attr_pairs(&input.attrs, "event")? {
        match name.to_string().as_str() {
            "rev" => rev = Some(as_int(&value)?),
            _ => return Err(unknown(&name, "`rev`")),
        }
    }
    let ident = &input.ident;
    let (impl_generics, type_generics, where_clause) = input.generics.split_for_impl();
    let kind = match &input.data {
        Data::Enum(data) => {
            if data.variants.is_empty() {
                return Err(Error::new(ident.span(), "an event enum needs at least one variant"));
            }
            let mut arms = Vec::new();
            for variant in &data.variants {
                let mut kind = LitStr::new(&variant.ident.to_string(), variant.ident.span());
                for (name, value) in attr_pairs(&variant.attrs, "event")? {
                    match name.to_string().as_str() {
                        "kind" => kind = as_str(&value)?,
                        _ => return Err(unknown(&name, "`kind`")),
                    }
                }
                let v = &variant.ident;
                arms.push(quote!(Self::#v { .. } => #kind));
            }
            quote!(match self { #(#arms,)* })
        }
        Data::Struct(_) => {
            let kind = LitStr::new(&ident.to_string(), ident.span());
            quote!(#kind)
        }
        Data::Union(_) => return Err(Error::new(ident.span(), "events cannot be unions")),
    };
    let rev = rev.map(|rev| quote!(fn rev(&self) -> u32 { #rev }));
    Ok(quote! {
        impl #impl_generics ::crucible_core::Event for #ident #type_generics #where_clause {
            fn kind(&self) -> &'static str { #kind }
            #rev
        }
    })
}

// ---------------------------------------------------------------------------------------------
// #[derive(Command)]
// ---------------------------------------------------------------------------------------------

/// `impl Command` from `#[command(reply = T, rejection = R, name = "...")]`: the name defaults
/// to the type's, the reply and rejection to `()`.
pub fn derive_command(input: TokenStream) -> Result<TokenStream> {
    let input: DeriveInput = syn::parse2(input)?;
    let ident = &input.ident;
    let mut name = LitStr::new(&ident.to_string(), ident.span());
    let mut reply: Type = syn::parse_quote!(());
    let mut rejection: Type = syn::parse_quote!(());
    for (key, value) in attr_pairs(&input.attrs, "command")? {
        match key.to_string().as_str() {
            "name" => name = as_str(&value)?,
            "reply" => reply = as_type(&value)?,
            "rejection" => rejection = as_type(&value)?,
            _ => return Err(unknown(&key, "`name`, `reply` or `rejection`")),
        }
    }
    let (impl_generics, type_generics, where_clause) = input.generics.split_for_impl();
    Ok(quote! {
        impl #impl_generics ::crucible_core::Command for #ident #type_generics #where_clause {
            const NAME: &'static str = #name;
            type Reply = #reply;
            type Rejection = #rejection;
        }
    })
}

// ---------------------------------------------------------------------------------------------
// #[aggregate]
// ---------------------------------------------------------------------------------------------

struct Handler {
    function: Ident,
    command: Type,
    reply: Option<Path>,
    takes_cx: bool,
}

/// The command type `C` of a handler `fn(state: &S, command: &C[, cx: &Cx])`.
fn handler(function: &ImplItemFn, reply: Option<Path>) -> Result<Handler> {
    let inputs: Vec<&FnArg> = function.sig.inputs.iter().collect();
    let shape = "a handler is `fn(state: &State, command: &Command) -> Result<Vec<Event>, \
                 Rejection>`, optionally with a third `cx: &Cx` parameter";
    if !(2..=3).contains(&inputs.len()) {
        return Err(Error::new(function.sig.span(), shape));
    }
    let command = match inputs.get(1) {
        Some(FnArg::Typed(arg)) => match arg.ty.as_ref() {
            Type::Reference(reference) => (*reference.elem).clone(),
            other => {
                return Err(Error::new(other.span(), "the command parameter must be `&Command`"));
            }
        },
        Some(other) => return Err(Error::new(other.span(), shape)),
        None => return Err(Error::new(function.sig.span(), shape)),
    };
    if let Some(FnArg::Receiver(receiver)) = inputs.first() {
        return Err(Error::new(receiver.span(), shape));
    }
    Ok(Handler {
        function: function.sig.ident.clone(),
        command,
        reply,
        takes_cx: inputs.len() == 3,
    })
}

/// `#[aggregate(state = S, event = E)]` on an inherent `impl`: implements `Aggregate` (with the
/// block's `evolve` and, if present, `initial`, else `S::default()`) and `Handles<C>` for each
/// `#[handles]` function (reply from `#[handles(reply = f)]`, else `Default::default()`), and
/// adds `handles_all`, which registers every handled command with the model builder.
pub fn aggregate(args: TokenStream, item: TokenStream) -> Result<TokenStream> {
    let mut block: ItemImpl = syn::parse2(item)?;
    if let Some((_, path, _)) = &block.trait_ {
        return Err(Error::new(path.span(), "#[aggregate] goes on an inherent impl block"));
    }
    let (mut state, mut event, mut name, mut state_rev) = (None, None, None, None);
    for (key, value) in pairs(args)? {
        match key.to_string().as_str() {
            "state" => state = Some(as_type(&value)?),
            "event" => event = Some(as_type(&value)?),
            "name" => name = Some(as_str(&value)?),
            "state_rev" => state_rev = Some(as_int(&value)?),
            _ => return Err(unknown(&key, "`state`, `event`, `name` or `state_rev`")),
        }
    }
    let span = Span::call_site();
    let state = state.ok_or_else(|| Error::new(span, "missing `state = YourState`"))?;
    let event = event.ok_or_else(|| Error::new(span, "missing `event = YourEvent`"))?;
    let ty = &block.self_ty;
    let name = match name {
        Some(name) => name,
        None => match ty.as_ref() {
            Type::Path(path) => match path.path.segments.last() {
                Some(last) => LitStr::new(&last.ident.to_string(), last.ident.span()),
                None => return Err(Error::new(ty.span(), "cannot name this type")),
            },
            other => return Err(Error::new(other.span(), "name the aggregate: `name = \"...\"`")),
        },
    };

    let mut handlers = Vec::new();
    let (mut has_initial, mut has_evolve) = (false, false);
    for item in &mut block.items {
        let ImplItem::Fn(function) = item else { continue };
        match function.sig.ident.to_string().as_str() {
            "initial" => has_initial = true,
            "evolve" => has_evolve = true,
            _ => {}
        }
        let mut reply = None;
        let mut marked = false;
        let mut kept = Vec::with_capacity(function.attrs.len());
        for attr in std::mem::take(&mut function.attrs) {
            if !attr.path().is_ident("handles") {
                kept.push(attr);
                continue;
            }
            if marked {
                return Err(Error::new(attr.span(), "#[handles] appears twice"));
            }
            marked = true;
            if let Meta::List(list) = &attr.meta {
                for (key, value) in pairs(list.tokens.clone())? {
                    match key.to_string().as_str() {
                        "reply" => reply = Some(as_path(&value)?),
                        _ => return Err(unknown(&key, "`reply`")),
                    }
                }
            }
        }
        function.attrs = kept;
        if marked {
            handlers.push(handler(function, reply)?);
        }
    }
    if !has_evolve {
        return Err(Error::new(
            block.self_ty.span(),
            "an aggregate needs `fn evolve(state: &mut State, event: &Event)` in this block",
        ));
    }
    if handlers.is_empty() {
        return Err(Error::new(
            block.self_ty.span(),
            "mark at least one command handler #[handles]",
        ));
    }

    let initial = if has_initial {
        quote!(#ty::initial())
    } else {
        quote!(::core::default::Default::default())
    };
    let state_rev = state_rev.map(|rev| quote!(const STATE_REV: u32 = #rev;));
    let impls = handlers.iter().map(|h| {
        let (function, command) = (&h.function, &h.command);
        let call = if h.takes_cx { quote!(#ty::#function(state, command, cx)) } else { quote!(#ty::#function(state, command)) };
        let reply = match &h.reply {
            Some(path) => quote!(#ty::#path(state, events)),
            None => quote!(::core::default::Default::default()),
        };
        quote! {
            impl ::crucible_core::Handles<#command> for #ty {
                #[allow(unused_variables)]
                fn decide(
                    state: &#state,
                    command: &#command,
                    cx: &::crucible_core::Cx<'_>,
                ) -> ::core::result::Result<::std::vec::Vec<#event>, <#command as ::crucible_core::Command>::Rejection> {
                    #call
                }

                #[allow(unused_variables)]
                fn reply(state: &#state, events: &[#event]) -> <#command as ::crucible_core::Command>::Reply {
                    #reply
                }
            }
        }
    });
    let commands = handlers.iter().map(|h| &h.command);
    Ok(quote! {
        #block

        impl ::crucible_core::Aggregate for #ty {
            const NAME: &'static str = #name;
            #state_rev
            type State = #state;
            type Event = #event;

            fn initial() -> #state {
                #initial
            }

            fn evolve(state: &mut #state, event: &#event) {
                #ty::evolve(state, event)
            }
        }

        #(#impls)*

        impl #ty {
            /// Registers every command this aggregate handles: `.aggregate::<A>(A::handles_all)`.
            pub fn handles_all(
                builder: ::crucible_core::AggregateBuilder<#ty>,
            ) -> ::crucible_core::AggregateBuilder<#ty> {
                builder #(.handles::<#commands>())*
            }
        }
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    fn error(result: Result<TokenStream>) -> String {
        match result {
            Ok(tokens) => panic!("expected an error, got {tokens}"),
            Err(error) => error.to_string(),
        }
    }

    #[test]
    fn events_are_named_after_variants() {
        let out = derive_event(quote! {
            #[event(rev = 2)]
            enum E { A { x: u8 }, #[event(kind = "Bee")] B(u8), C }
        })
        .unwrap()
        .to_string();
        assert!(out.contains("Self :: A { .. } => \"A\""), "{out}");
        assert!(out.contains("Self :: B { .. } => \"Bee\""), "{out}");
        assert!(out.contains("fn rev (& self) -> u32 { 2 }"), "{out}");
        let single = derive_event(quote!(
            struct Opened {
                owner: String,
            }
        ))
        .unwrap()
        .to_string();
        assert!(single.contains("\"Opened\""), "{single}");
        assert!(!single.contains("fn rev"), "{single}");
        assert!(
            error(derive_event(quote!(
                enum E {}
            )))
            .contains("at least one variant")
        );
        assert!(
            error(derive_event(quote!(
                #[event(version = 2)]
                struct S;
            )))
            .contains("unknown argument `version`")
        );
    }

    #[test]
    fn commands_default_their_name_reply_and_rejection() {
        let out = derive_command(quote!(
            struct Open {
                owner: String,
            }
        ))
        .unwrap()
        .to_string();
        assert!(out.contains("const NAME : & 'static str = \"Open\""), "{out}");
        assert!(out.contains("type Reply = ()"), "{out}");
        let out = derive_command(quote! {
            #[command(reply = Balance, rejection = Rejection, name = "Withdraw.v2")]
            struct Withdraw { amount: u64 }
        })
        .unwrap()
        .to_string();
        assert!(out.contains("\"Withdraw.v2\""), "{out}");
        assert!(out.contains("type Reply = Balance"), "{out}");
        assert!(out.contains("type Rejection = Rejection"), "{out}");
    }

    #[test]
    fn aggregates_find_handlers_and_infer_their_commands() {
        let out = aggregate(
            quote!(state = S, event = E),
            quote! {
                impl Account {
                    fn evolve(state: &mut S, event: &E) {}
                    #[handles]
                    fn open(state: &S, command: &Open) -> Result<Vec<E>, R> { Ok(vec![]) }
                    #[handles(reply = balance)]
                    fn deposit(state: &S, command: &Deposit, cx: &Cx) -> Result<Vec<E>, R> { Ok(vec![]) }
                    fn balance(state: &S, events: &[E]) -> u64 { 0 }
                }
            },
        )
        .unwrap()
        .to_string();
        assert!(out.contains("const NAME : & 'static str = \"Account\""), "{out}");
        assert!(out.contains("Handles < Open > for Account"), "{out}");
        assert!(out.contains("Account :: open (state , command)"), "{out}");
        assert!(out.contains("Account :: deposit (state , command , cx)"), "{out}");
        assert!(out.contains("Account :: balance (state , events)"), "{out}");
        assert!(out.contains(". handles :: < Open > () . handles :: < Deposit > ()"), "{out}");
        assert!(!out.contains("# [handles"), "the marker attributes are removed: {out}");
    }

    #[test]
    fn aggregate_mistakes_are_explained() {
        let no_evolve = aggregate(
            quote!(state = S, event = E),
            quote!(impl A { #[handles] fn f(s: &S, c: &C) -> Result<Vec<E>, R> { todo!() } }),
        );
        assert!(error(no_evolve).contains("needs `fn evolve"));
        let by_value = aggregate(
            quote!(state = S, event = E),
            quote!(impl A { fn evolve(s: &mut S, e: &E) {} #[handles] fn f(s: &S, c: C) -> Result<Vec<E>, R> { todo!() } }),
        );
        assert!(error(by_value).contains("must be `&Command`"));
        let no_state =
            aggregate(quote!(event = E), quote!(impl A { fn evolve(s: &mut S, e: &E) {} }));
        assert!(error(no_state).contains("missing `state"));
        let none = aggregate(
            quote!(state = S, event = E),
            quote!(impl A { fn evolve(s: &mut S, e: &E) {} }),
        );
        assert!(error(none).contains("at least one command handler"));
    }
}
