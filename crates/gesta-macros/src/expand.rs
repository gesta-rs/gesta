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
/// `#[event(kind = "...")]`. Revisions are per kind: `#[event(rev = N, upcast = [f1, …])]` on a
/// variant (or on a struct event), where `f1` upcasts rev 1 to 2 and so on; `rev` on an enum sets
/// the default for its variants. Every kind is listed in `revisions()`, so models can check
/// that each revision has a path to the current one.
pub fn derive_event(input: TokenStream) -> Result<TokenStream> {
    let input: DeriveInput = syn::parse2(input)?;
    let is_struct = matches!(input.data, Data::Struct(_));
    let mut default_rev = None;
    let mut type_upcast = None;
    for (name, value) in attr_pairs(&input.attrs, "event")? {
        match name.to_string().as_str() {
            "rev" => default_rev = Some(as_rev(&value)?),
            "upcast" if is_struct => type_upcast = Some(as_paths(&value)?),
            "upcast" => {
                return Err(Error::new(name.span(), "put `upcast` on the variant it upcasts"));
            }
            _ => return Err(unknown(&name, "`rev` or `upcast`")),
        }
    }
    let ident = &input.ident;
    let (impl_generics, type_generics, where_clause) = input.generics.split_for_impl();
    // (pattern, kind, rev, upcasters) per kind.
    let mut kinds: Vec<(TokenStream, LitStr, u32, Vec<Path>)> = Vec::new();
    match &input.data {
        Data::Enum(data) => {
            if data.variants.is_empty() {
                return Err(Error::new(ident.span(), "an event enum needs at least one variant"));
            }
            for variant in &data.variants {
                let mut kind = LitStr::new(&variant.ident.to_string(), variant.ident.span());
                let (mut rev, mut upcast) = (None, Vec::new());
                for (name, value) in attr_pairs(&variant.attrs, "event")? {
                    match name.to_string().as_str() {
                        "kind" => kind = as_str(&value)?,
                        "rev" => rev = Some(as_rev(&value)?),
                        "upcast" => upcast = as_paths(&value)?,
                        _ => return Err(unknown(&name, "`kind`, `rev` or `upcast`")),
                    }
                }
                let rev = rev.or(default_rev).unwrap_or(1);
                check_upcasts(&variant.ident, rev, &upcast)?;
                let v = &variant.ident;
                kinds.push((quote!(Self::#v { .. }), kind, rev, upcast));
            }
        }
        Data::Struct(_) => {
            let rev = default_rev.unwrap_or(1);
            let upcast = type_upcast.unwrap_or_default();
            check_upcasts(ident, rev, &upcast)?;
            kinds.push((quote!(_), LitStr::new(&ident.to_string(), ident.span()), rev, upcast));
        }
        Data::Union(_) => return Err(Error::new(ident.span(), "events cannot be unions")),
    }
    let kind_arms = kinds.iter().map(|(pattern, kind, _, _)| quote!(#pattern => #kind));
    let rev = kinds.iter().any(|(_, _, rev, _)| *rev != 1).then(|| {
        let arms = kinds.iter().map(|(pattern, _, rev, _)| quote!(#pattern => #rev));
        quote!(fn rev(&self) -> u32 { match self { #(#arms,)* } })
    });
    let revisions = kinds.iter().map(|(_, kind, rev, _)| quote!((#kind, #rev)));
    let upcasters: Vec<TokenStream> = kinds
        .iter()
        .flat_map(|(_, kind, _, upcast)| {
            upcast.iter().zip(1u32..).map(move |(up, from)| {
                quote!(::gesta_core::Upcaster { kind: #kind, from: #from, up: #up })
            })
        })
        .collect();
    let upcasters = (!upcasters.is_empty()).then(|| {
        quote! {
            fn upcasters() -> &'static [::gesta_core::Upcaster] {
                const UPCASTERS: &[::gesta_core::Upcaster] = &[#(#upcasters,)*];
                UPCASTERS
            }
        }
    });
    Ok(quote! {
        impl #impl_generics ::gesta_core::Event for #ident #type_generics #where_clause {
            fn kind(&self) -> &'static str { match self { #(#kind_arms,)* } }
            #rev
            fn revisions() -> &'static [(&'static str, u32)] { &[#(#revisions,)*] }
            #upcasters
        }
    })
}

fn as_rev(expr: &Expr) -> Result<u32> {
    let rev: u32 = as_int(expr)?.base10_parse()?;
    if rev == 0 {
        return Err(Error::new(expr.span(), "revisions start at 1"));
    }
    Ok(rev)
}

/// `upcast = f` or `upcast = [f1, f2, …]`.
fn as_paths(expr: &Expr) -> Result<Vec<Path>> {
    match expr {
        Expr::Array(array) => array.elems.iter().map(as_path).collect(),
        other => Ok(vec![as_path(other)?]),
    }
}

/// A kind at rev N needs exactly one upcaster from each older revision, in order.
fn check_upcasts(at: &Ident, rev: u32, upcast: &[Path]) -> Result<()> {
    let needed = rev as usize - 1;
    if upcast.len() == needed {
        return Ok(());
    }
    let span = upcast.first().map_or(at.span(), Spanned::span);
    Err(Error::new(
        span,
        format!(
            "rev = {rev} needs {needed} upcaster(s), from rev 1 up to rev {rev} in order (`upcast = [..]`), not {}",
            upcast.len()
        ),
    ))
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
        impl #impl_generics ::gesta_core::Command for #ident #type_generics #where_clause {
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
            // Any `u32` constant expression: a literal, or a const chosen by a cargo feature.
            "state_rev" => state_rev = Some(value),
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
            impl ::gesta_core::Handles<#command> for #ty {
                #[allow(unused_variables)]
                fn decide(
                    state: &#state,
                    command: &#command,
                    cx: &::gesta_core::Cx<'_>,
                ) -> ::core::result::Result<::std::vec::Vec<#event>, <#command as ::gesta_core::Command>::Rejection> {
                    #call
                }

                #[allow(unused_variables)]
                fn reply(state: &#state, events: &[#event]) -> <#command as ::gesta_core::Command>::Reply {
                    #reply
                }
            }
        }
    });
    let commands = handlers.iter().map(|h| &h.command);
    Ok(quote! {
        #block

        impl ::gesta_core::Aggregate for #ty {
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
                builder: ::gesta_core::AggregateBuilder<#ty>,
            ) -> ::gesta_core::AggregateBuilder<#ty> {
                builder #(.handles::<#commands>())*
            }
        }
    })
}

// ---------------------------------------------------------------------------------------------
// #[saga]
// ---------------------------------------------------------------------------------------------

/// The type `T` of parameter `index`, which must be `&T`.
fn param_type(function: &ImplItemFn, index: usize, shape: &str) -> Result<Type> {
    match function.sig.inputs.iter().nth(index) {
        Some(FnArg::Typed(arg)) => match arg.ty.as_ref() {
            Type::Reference(reference) => Ok((*reference.elem).clone()),
            other => Err(Error::new(other.span(), shape)),
        },
        Some(other) => Err(Error::new(other.span(), shape)),
        None => Err(Error::new(function.sig.span(), shape)),
    }
}

/// What a `#[saga]` block's marked functions say, by role.
#[derive(Default)]
struct SagaParts {
    /// (aggregate, function) for `#[keys(A)]`, `#[start(A)]` and `#[on(A)]`.
    keys: Vec<(Path, Ident)>,
    start: Vec<(Path, Ident)>,
    on: Vec<(Path, Ident)>,
    /// (rewrite, function) for `#[reply(rewrite = R)]` and `#[rejected(rewrite = R)]`, and
    /// (aggregate, function) for `#[reply(delete = A)]` and `#[rejected(delete = A)]`.
    rewritten: Vec<(Path, Ident)>,
    rewrite_failed: Vec<(Path, Ident)>,
    deleted: Vec<(Path, Ident)>,
    delete_failed: Vec<(Path, Ident)>,
    /// (what the command goes to, command, function) for `#[reply(..)]` and `#[rejected(..)]`.
    reply: Vec<(Named, Type, Ident)>,
    rejected: Vec<(Named, Type, Ident)>,
    timeout: Option<Ident>,
    retention: bool,
}

/// What a saga role's attribute names: an aggregate (`#[reply(Account)]`), a decision
/// (`#[reply(decision = Move)]`), a rewrite (`#[reply(rewrite = SealNotes)]`) or a delete
/// (`#[reply(delete = Account)]`). Only outcome handlers may name the last three.
#[derive(Clone)]
enum Named {
    Aggregate(Path),
    Decision(Path),
    Rewrite(Path),
    Delete(Path),
}

impl Named {
    fn parse(tokens: TokenStream) -> Result<Self> {
        if let Ok(pair) = syn::parse2::<syn::MetaNameValue>(tokens.clone()) {
            let path = as_path(&pair.value)?;
            return match pair.path.get_ident().map(ToString::to_string).as_deref() {
                Some("decision") => Ok(Named::Decision(path)),
                Some("rewrite") => Ok(Named::Rewrite(path)),
                Some("delete") => Ok(Named::Delete(path)),
                _ => Err(Error::new(
                    pair.path.span(),
                    "expected an aggregate, `decision = YourDecision`, `rewrite = YourRewrite` \
                     or `delete = YourAggregate`",
                )),
            };
        }
        Ok(Named::Aggregate(syn::parse2::<Path>(tokens)?))
    }

    fn path(&self) -> &Path {
        match self {
            Named::Aggregate(path)
            | Named::Decision(path)
            | Named::Rewrite(path)
            | Named::Delete(path) => path,
        }
    }

    fn same(&self, other: &Named) -> bool {
        std::mem::discriminant(self) == std::mem::discriminant(other)
            && same(self.path(), other.path())
    }
}

fn same(a: &impl quote::ToTokens, b: &impl quote::ToTokens) -> bool {
    a.to_token_stream().to_string() == b.to_token_stream().to_string()
}

/// A rewrite, or an aggregate deleted, with its `#[reply]` handler, if any, and its `#[rejected]`
/// one.
type Erasure<'a> = (&'a Path, Option<&'a Ident>, &'a Ident);

/// The rewrites or deletes (`role`) a saga hears, in the order it names them. Each needs a handler
/// for its failure: nothing was erased, or not all of it, and nobody else is told.
fn erasures<'a>(
    role: &str,
    done: &'a [(Path, Ident)],
    failed: &'a [(Path, Ident)],
) -> Result<Vec<Erasure<'a>>> {
    let find = |list: &'a [(Path, Ident)], path: &Path| {
        let mut found = list.iter().filter(|(named, _)| same(named, path));
        let first = found.next().map(|(_, f)| f);
        match found.next() {
            Some((again, _)) => {
                Err(Error::new(again.span(), format!("a {role}'s handler appears twice")))
            }
            None => Ok(first),
        }
    };
    let mut erasures: Vec<Erasure<'a>> = Vec::new();
    for (path, _) in done.iter().chain(failed) {
        if erasures.iter().any(|(seen, ..)| same(*seen, path)) {
            continue;
        }
        let on_done = find(done, path)?;
        let on_failed = find(failed, path)?.ok_or_else(|| {
            let named = quote!(#path).to_string().replace(' ', "");
            Error::new(
                path.span(),
                format!(
                    "a {role} can fail: say what the saga does then, with \
                     `#[rejected({role} = {named})]`"
                ),
            )
        })?;
        erasures.push((path, on_done, on_failed));
    }
    Ok(erasures)
}

/// `#[saga(state = S)]` on an inherent `impl`: implements `Saga`, a `SagaOf<A>` for each
/// aggregate it reads, a `SagaSends<C>` for each command it sends, and adds `wire`.
pub fn saga(args: TokenStream, item: TokenStream) -> Result<TokenStream> {
    use quote::ToTokens;
    let mut block: ItemImpl = syn::parse2(item)?;
    if let Some((_, path, _)) = &block.trait_ {
        return Err(Error::new(path.span(), "#[saga] goes on an inherent impl block"));
    }
    let (mut state, mut name) = (None, None);
    for (key, value) in pairs(args)? {
        match key.to_string().as_str() {
            "state" => state = Some(as_type(&value)?),
            "name" => name = Some(as_str(&value)?),
            _ => return Err(unknown(&key, "`state` or `name`")),
        }
    }
    let state =
        state.ok_or_else(|| Error::new(Span::call_site(), "missing `state = YourState`"))?;
    let ty = block.self_ty.clone();
    let name = match name {
        Some(name) => name,
        None => match ty.as_ref() {
            Type::Path(path) => match path.path.segments.last() {
                Some(last) => LitStr::new(&last.ident.to_string(), last.ident.span()),
                None => return Err(Error::new(ty.span(), "cannot name this type")),
            },
            other => return Err(Error::new(other.span(), "name the saga: `name = \"...\"`")),
        },
    };

    let roles = ["keys", "start", "on", "reply", "rejected", "timeout"];
    let mut parts = SagaParts::default();
    for item in &mut block.items {
        let ImplItem::Fn(function) = item else { continue };
        if function.sig.ident == "retention" {
            parts.retention = true;
        }
        let mut marked: Option<(String, Option<Named>, Span)> = None;
        let mut kept = Vec::with_capacity(function.attrs.len());
        for attr in std::mem::take(&mut function.attrs) {
            let Some(role) = roles.iter().find(|role| attr.path().is_ident(role)) else {
                kept.push(attr);
                continue;
            };
            if marked.is_some() {
                return Err(Error::new(attr.span(), "a function has one saga role"));
            }
            let named = match &attr.meta {
                Meta::List(list) => Some(Named::parse(list.tokens.clone())?),
                _ => None,
            };
            marked = Some((role.to_string(), named, attr.span()));
        }
        function.attrs = kept;
        let Some((role, named, span)) = marked else { continue };
        let ident = function.sig.ident.clone();
        let aggregate_needed =
            || Error::new(span, format!("name the aggregate: `#[{role}(YourAggregate)]`"));
        let needs = |named: Option<Named>| match named {
            Some(Named::Aggregate(path)) => Ok(path),
            _ => Err(aggregate_needed()),
        };
        let target = |named: Option<Named>| named.ok_or_else(aggregate_needed);
        let outcome = "an outcome handler is `fn(state: &mut State, command: &Command, \
                       reply_or_rejection: &R, steps: &mut Steps)`";
        // A rewrite's and a delete's handlers are keyed by what they name, not by a command.
        let named = match (role.as_str(), named) {
            ("reply", Some(Named::Rewrite(rewrite))) => {
                parts.rewritten.push((rewrite, ident));
                continue;
            }
            ("rejected", Some(Named::Rewrite(rewrite))) => {
                parts.rewrite_failed.push((rewrite, ident));
                continue;
            }
            ("reply", Some(Named::Delete(aggregate))) => {
                parts.deleted.push((aggregate, ident));
                continue;
            }
            ("rejected", Some(Named::Delete(aggregate))) => {
                parts.delete_failed.push((aggregate, ident));
                continue;
            }
            (_, named) => named,
        };
        match role.as_str() {
            "keys" => parts.keys.push((needs(named)?, ident)),
            "start" => parts.start.push((needs(named)?, ident)),
            "on" => parts.on.push((needs(named)?, ident)),
            "reply" => {
                let command = param_type(function, 1, outcome)?;
                parts.reply.push((target(named)?, command, ident));
            }
            "rejected" => {
                let command = param_type(function, 1, outcome)?;
                parts.rejected.push((target(named)?, command, ident));
            }
            _ => {
                if named.is_some() {
                    return Err(Error::new(span, "`#[timeout]` takes no aggregate"));
                }
                if parts.timeout.replace(ident).is_some() {
                    return Err(Error::new(span, "#[timeout] appears twice"));
                }
            }
        }
    }
    if parts.start.is_empty() {
        return Err(Error::new(
            ty.span(),
            "a saga needs a `#[start(Aggregate)]` function: an event must start it",
        ));
    }

    // One `SagaOf<A>` per aggregate read, which needs its keys.
    let mut aggregates: Vec<Path> = Vec::new();
    for (aggregate, _) in parts.start.iter().chain(&parts.on).chain(&parts.keys) {
        if !aggregates.iter().any(|seen| same(seen, aggregate)) {
            aggregates.push(aggregate.clone());
        }
    }
    let find = |list: &[(Path, Ident)], aggregate: &Path| {
        list.iter().find(|(a, _)| same(a, aggregate)).map(|(_, f)| f.clone())
    };
    let mut saga_of = Vec::new();
    for aggregate in &aggregates {
        let keys = find(&parts.keys, aggregate).ok_or_else(|| {
            Error::new(
                aggregate.span(),
                format!(
                    "a saga that reads {} needs `#[keys({})]`",
                    aggregate.to_token_stream(),
                    aggregate.to_token_stream()
                ),
            )
        })?;
        let event = quote!(<#aggregate as ::gesta_core::Aggregate>::Event);
        let start = match find(&parts.start, aggregate) {
            Some(f) => quote!(#ty::#f(event, steps)),
            None => quote!(::core::option::Option::None),
        };
        let on = find(&parts.on, aggregate).map(|f| {
            quote! {
                fn on(
                    state: &mut #state,
                    event: &::gesta_core::Envelope<#event>,
                    steps: &mut ::gesta_core::Steps,
                ) {
                    #ty::#f(state, event, steps)
                }
            }
        });
        saga_of.push(quote! {
            impl ::gesta_core::SagaOf<#aggregate> for #ty {
                fn keys(event: &::gesta_core::Envelope<#event>) -> ::gesta_core::Keys {
                    #ty::#keys(event)
                }

                #[allow(unused_variables)]
                fn start(
                    event: &::gesta_core::Envelope<#event>,
                    steps: &mut ::gesta_core::Steps,
                ) -> ::core::option::Option<#state> {
                    #start
                }

                #on
            }
        });
    }

    // One `SagaSends<C>` per command sent; one registration per (aggregate or decision, command).
    let mut commands: Vec<(Named, Type)> = Vec::new();
    for (named, command, _) in parts.reply.iter().chain(&parts.rejected) {
        if let Some((seen, _)) = commands.iter().find(|(_, c)| same(c, command)) {
            if !seen.same(named) {
                return Err(Error::new(
                    named.path().span(),
                    "a command's reply and rejection handlers name the same aggregate or decision",
                ));
            }
        } else {
            commands.push((named.clone(), command.clone()));
        }
    }
    let mut sends = Vec::new();
    for (_, command) in &commands {
        let handler = |list: &[(Named, Type, Ident)]| {
            list.iter().find(|(_, c, _)| same(c, command)).map(|(_, _, f)| f.clone())
        };
        let on_reply = match handler(&parts.reply) {
            Some(f) => quote!(#ty::#f(state, command, reply, steps)),
            None => quote!(),
        };
        let on_rejection = match handler(&parts.rejected) {
            Some(f) => quote!(#ty::#f(state, command, rejection, steps)),
            None => quote!(),
        };
        sends.push(quote! {
            impl ::gesta_core::SagaSends<#command> for #ty {
                #[allow(unused_variables)]
                fn on_reply(
                    state: &mut #state,
                    command: &#command,
                    reply: &<#command as ::gesta_core::Command>::Reply,
                    steps: &mut ::gesta_core::Steps,
                ) {
                    #on_reply
                }

                #[allow(unused_variables)]
                fn on_rejection(
                    state: &mut #state,
                    command: &#command,
                    rejection: &<#command as ::gesta_core::Command>::Rejection,
                    steps: &mut ::gesta_core::Steps,
                ) {
                    #on_rejection
                }
            }
        });
    }

    // One `SagaRewrites<R>` per rewrite sent, and one `SagaDeletes<A>` per aggregate deleted.
    let mut rewrite_impls = Vec::new();
    let rewrites = erasures("rewrite", &parts.rewritten, &parts.rewrite_failed)?;
    for (rewrite, done, failed) in &rewrites {
        let on_done = done.map(|f| quote!(#ty::#f(state, id, input, done, steps)));
        let input = quote!(<#rewrite as ::gesta_core::Rewrite>::Input);
        rewrite_impls.push(quote! {
            impl ::gesta_core::SagaRewrites<#rewrite> for #ty {
                #[allow(unused_variables)]
                fn on_rewritten(
                    state: &mut #state,
                    id: &str,
                    input: &#input,
                    done: &::gesta_core::RewriteDone,
                    steps: &mut ::gesta_core::Steps,
                ) {
                    #on_done
                }

                fn on_rewrite_failed(
                    state: &mut #state,
                    id: &str,
                    input: &#input,
                    failure: &::gesta_core::RewriteFailure,
                    steps: &mut ::gesta_core::Steps,
                ) {
                    #ty::#failed(state, id, input, failure, steps)
                }
            }
        });
    }
    let mut delete_impls = Vec::new();
    let deletes = erasures("delete", &parts.deleted, &parts.delete_failed)?;
    for (aggregate, done, failed) in &deletes {
        let on_done = done.map(|f| quote!(#ty::#f(state, id, done, steps)));
        delete_impls.push(quote! {
            impl ::gesta_core::SagaDeletes<#aggregate> for #ty {
                #[allow(unused_variables)]
                fn on_deleted(
                    state: &mut #state,
                    id: &str,
                    done: &::gesta_core::RewriteDone,
                    steps: &mut ::gesta_core::Steps,
                ) {
                    #on_done
                }

                fn on_delete_failed(
                    state: &mut #state,
                    id: &str,
                    failure: &::gesta_core::RewriteFailure,
                    steps: &mut ::gesta_core::Steps,
                ) {
                    #ty::#failed(state, id, failure, steps)
                }
            }
        });
    }
    let rewrites = rewrites.iter().map(|(rewrite, ..)| rewrite);
    let deleted = deletes.iter().map(|(aggregate, ..)| aggregate);

    let on_timeout = parts.timeout.map(|f| {
        quote! {
            fn on_timeout(state: &mut #state, key: &str, steps: &mut ::gesta_core::Steps) {
                #ty::#f(state, key, steps)
            }
        }
    });
    let retention = parts.retention.then(|| {
        quote! {
            fn retention() -> ::gesta_core::Millis {
                #ty::retention()
            }
        }
    });
    let reads = aggregates.iter();
    let sent = commands.iter().map(|(named, command)| match named {
        Named::Decision(decision) => quote!(.decides::<#decision>()),
        // Only aggregates and decisions reach the command handlers.
        Named::Aggregate(aggregate) | Named::Rewrite(aggregate) | Named::Delete(aggregate) => {
            quote!(.sends::<#aggregate, #command>())
        }
    });
    Ok(quote! {
        #block

        impl ::gesta_core::Saga for #ty {
            const NAME: &'static str = #name;
            type State = #state;
            #on_timeout
            #retention
        }

        #(#saga_of)*

        #(#sends)*

        #(#rewrite_impls)*

        #(#delete_impls)*

        impl #ty {
            /// Registers what this saga reads and sends: `.saga::<S>(S::wire)`.
            pub fn wire(
                builder: ::gesta_core::SagaBuilder<#ty>,
            ) -> ::gesta_core::SagaBuilder<#ty> {
                builder
                    #(.of::<#reads>())*
                    #(#sent)*
                    #(.rewrites::<#rewrites>())*
                    #(.deletes::<#deleted>())*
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
            enum E {
                #[event(upcast = a_v1)]
                A { x: u8 },
                #[event(kind = "Bee", rev = 3, upcast = [b_v1, up::b_v2])]
                B(u8),
                #[event(rev = 1)]
                C,
            }
        })
        .unwrap()
        .to_string();
        assert!(out.contains("Self :: A { .. } => \"A\""), "{out}");
        assert!(out.contains("Self :: B { .. } => \"Bee\""), "{out}");
        assert!(out.contains("Self :: A { .. } => 2u32"), "{out}");
        assert!(out.contains("Self :: C { .. } => 1u32"), "{out}");
        assert!(out.contains("(\"A\" , 2u32) , (\"Bee\" , 3u32) , (\"C\" , 1u32)"), "{out}");
        assert!(out.contains("kind : \"A\" , from : 1u32 , up : a_v1"), "{out}");
        assert!(out.contains("kind : \"Bee\" , from : 2u32 , up : up :: b_v2"), "{out}");
        // Every revision needs its upcaster, in order.
        let missing = error(derive_event(quote! {
            enum E { #[event(rev = 3, upcast = [b_v1])] B(u8) }
        }));
        assert!(missing.contains("rev = 3 needs 2 upcaster(s)"), "{missing}");
        let defaulted = error(derive_event(quote! {
            #[event(rev = 2)]
            enum E { A }
        }));
        assert!(defaulted.contains("rev = 2 needs 1 upcaster(s)"), "{defaulted}");
        assert!(
            error(derive_event(quote! {
                #[event(upcast = f)]
                enum E { A }
            }))
            .contains("on the variant")
        );
        assert!(
            error(derive_event(quote!(
                #[event(rev = 0)]
                struct S;
            )))
            .contains("start at 1")
        );
        let upcast_struct = derive_event(quote!(
            #[event(rev = 2, upcast = opened_v1)]
            struct Opened;
        ))
        .unwrap()
        .to_string();
        assert!(upcast_struct.contains("_ => 2u32"), "{upcast_struct}");
        let single = derive_event(quote!(
            struct Opened {
                owner: String,
            }
        ))
        .unwrap()
        .to_string();
        assert!(single.contains("\"Opened\""), "{single}");
        assert!(!single.contains("fn rev (& self)"), "{single}");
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

    #[test]
    fn a_saga_needs_a_start_and_keys_for_what_it_reads() {
        let no_start = saga(
            quote!(state = S),
            quote! {
                impl Pay {
                    #[keys(Account)]
                    fn key(e: &Envelope<E>) -> Keys { Keys::none() }
                }
            },
        );
        assert!(error(no_start).contains("#[start(Aggregate)]"));
        let no_keys = saga(
            quote!(state = S),
            quote! {
                impl Pay {
                    #[start(Account)]
                    fn start(e: &Envelope<E>, steps: &mut Steps) -> Option<S> { None }
                }
            },
        );
        assert!(error(no_keys).contains("needs `#[keys(Account)]`"));
        let bare = saga(
            quote!(state = S),
            quote! {
                impl Pay {
                    #[start]
                    fn start(e: &Envelope<E>, steps: &mut Steps) -> Option<S> { None }
                }
            },
        );
        assert!(error(bare).contains("`#[start(YourAggregate)]`"));
    }

    #[test]
    fn a_saga_registers_each_command_once() {
        let out = saga(
            quote!(state = S),
            quote! {
                impl Pay {
                    #[keys(Account)]
                    fn key(e: &Envelope<E>) -> Keys { Keys::none() }
                    #[start(Account)]
                    fn start(e: &Envelope<E>, steps: &mut Steps) -> Option<S> { None }
                    #[reply(Account)]
                    fn debited(s: &mut S, c: &Debit, r: &Balance, steps: &mut Steps) {}
                    #[rejected(Account)]
                    fn refused(s: &mut S, c: &Debit, r: &Rejection, steps: &mut Steps) {}
                }
            },
        )
        .unwrap()
        .to_string();
        assert_eq!(out.matches(". sends :: < Account , Debit > ()").count(), 1, "{out}");
        assert_eq!(out.matches("SagaSends < Debit >").count(), 1, "{out}");
    }

    #[test]
    fn a_sagas_outcome_handlers_may_name_a_decision() {
        let out = saga(
            quote!(state = S),
            quote! {
                impl Pay {
                    #[keys(Account)]
                    fn key(e: &Envelope<E>) -> Keys { Keys::none() }
                    #[start(Account)]
                    fn start(e: &Envelope<E>, steps: &mut Steps) -> Option<S> { None }
                    #[reply(decision = Move)]
                    fn moved(s: &mut S, c: &MoveMoney, r: &Moved, steps: &mut Steps) {}
                    #[rejected(decision = Move)]
                    fn refused(s: &mut S, c: &MoveMoney, r: &Rejection, steps: &mut Steps) {}
                }
            },
        )
        .unwrap()
        .to_string();
        assert_eq!(out.matches(". decides :: < Move > ()").count(), 1, "{out}");
        assert_eq!(out.matches("SagaSends < MoveMoney >").count(), 1, "{out}");
        assert_eq!(out.matches(". sends ::").count(), 0, "{out}");
    }

    #[test]
    fn a_decision_names_only_outcome_handlers_and_the_same_one_for_both() {
        let error = |item: TokenStream| saga(quote!(state = S), item).unwrap_err().to_string();
        let mixed = quote! {
            impl Pay {
                #[keys(Account)]
                fn key(e: &Envelope<E>) -> Keys { Keys::none() }
                #[start(Account)]
                fn start(e: &Envelope<E>, steps: &mut Steps) -> Option<S> { None }
                #[reply(Account)]
                fn moved(s: &mut S, c: &MoveMoney, r: &Moved, steps: &mut Steps) {}
                #[rejected(decision = Move)]
                fn refused(s: &mut S, c: &MoveMoney, r: &Rejection, steps: &mut Steps) {}
            }
        };
        assert!(error(mixed).contains("name the same aggregate or decision"));
        let started = quote! {
            impl Pay {
                #[start(decision = Move)]
                fn start(e: &Envelope<E>, steps: &mut Steps) -> Option<S> { None }
            }
        };
        assert!(error(started).contains("`#[start(YourAggregate)]`"));
        let other = quote! {
            impl Pay {
                #[keys(Account)]
                fn key(e: &Envelope<E>) -> Keys { Keys::none() }
                #[start(Account)]
                fn start(e: &Envelope<E>, steps: &mut Steps) -> Option<S> { None }
                #[reply(aggregate = Account)]
                fn moved(s: &mut S, c: &MoveMoney, r: &Moved, steps: &mut Steps) {}
            }
        };
        assert!(error(other).contains("`decision = YourDecision`"));
    }

    #[test]
    fn a_sagas_outcome_handlers_may_name_a_rewrite_or_a_delete() {
        let out = saga(
            quote!(state = S),
            quote! {
                impl Sweep {
                    #[keys(Account)]
                    fn key(e: &Envelope<E>) -> Keys { Keys::none() }
                    #[start(Account)]
                    fn start(e: &Envelope<E>, steps: &mut Steps) -> Option<S> { None }
                    #[reply(rewrite = SealNotes)]
                    fn sealed(s: &mut S, id: &str, i: &(), d: &RewriteDone, steps: &mut Steps) {}
                    #[rejected(rewrite = SealNotes)]
                    fn failed(s: &mut S, id: &str, i: &(), f: &RewriteFailure, steps: &mut Steps) {}
                    #[reply(delete = Account)]
                    fn deleted(s: &mut S, id: &str, d: &RewriteDone, steps: &mut Steps) {}
                    #[rejected(delete = Account)]
                    fn kept(s: &mut S, id: &str, f: &RewriteFailure, steps: &mut Steps) {}
                }
            },
        )
        .unwrap()
        .to_string();
        assert_eq!(out.matches("fn on_delete_failed").count(), 1, "{out}");
        assert!(out.contains("Sweep :: kept (state , id , failure , steps)"), "{out}");
        assert_eq!(out.matches(". rewrites :: < SealNotes > ()").count(), 1, "{out}");
        assert_eq!(out.matches(". deletes :: < Account > ()").count(), 1, "{out}");
        assert_eq!(out.matches("SagaRewrites < SealNotes >").count(), 1, "{out}");
        assert_eq!(out.matches("SagaDeletes < Account >").count(), 1, "{out}");
        assert_eq!(out.matches(". sends ::").count(), 0, "{out}");
    }

    /// A saga of `Account` with `handlers`.
    fn sweep(handlers: TokenStream) -> Result<TokenStream> {
        saga(
            quote!(state = S),
            quote! {
                impl Sweep {
                    #[keys(Account)]
                    fn key(e: &Envelope<E>) -> Keys { Keys::none() }
                    #[start(Account)]
                    fn start(e: &Envelope<E>, steps: &mut Steps) -> Option<S> { None }
                    #handlers
                }
            },
        )
    }

    #[test]
    fn a_saga_says_what_a_failed_rewrite_or_delete_does() {
        for (reply, rejected) in [
            (quote!(#[reply(delete = Account)]), "`#[rejected(delete = Account)]`"),
            (quote!(#[reply(rewrite = SealNotes)]), "`#[rejected(rewrite = SealNotes)]`"),
        ] {
            let error = sweep(quote!(#reply fn done() {})).unwrap_err().to_string();
            assert!(error.contains(rejected), "{error}");
        }
        // One that only hears failures is a choice made.
        let out = sweep(quote!(
            #[rejected(delete = Account)]
            fn kept() {}
        ))
        .unwrap()
        .to_string();
        assert_eq!(out.matches(". deletes :: < Account > ()").count(), 1, "{out}");
    }

    #[test]
    fn a_rewrites_or_deletes_handler_appears_once() {
        for attribute in [
            quote!(#[reply(delete = Account)]),
            quote!(#[rejected(delete = Account)]),
            quote!(#[reply(rewrite = SealNotes)]),
            quote!(#[rejected(rewrite = SealNotes)]),
        ] {
            let twice = quote!(#attribute fn one() {} #attribute fn other() {});
            let error = sweep(twice).unwrap_err().to_string();
            assert!(error.contains("appears twice"), "{attribute}: {error}");
        }
    }

    #[test]
    fn a_rewrite_names_only_outcomes() {
        let started = quote! {
            impl Sweep {
                #[start(rewrite = SealNotes)]
                fn start(e: &Envelope<E>, steps: &mut Steps) -> Option<S> { None }
            }
        };
        let error = saga(quote!(state = S), started).unwrap_err().to_string();
        assert!(error.contains("`#[start(YourAggregate)]`"), "{error}");
    }
}
