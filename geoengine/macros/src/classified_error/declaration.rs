//! The attribute `#[classified_error]`: declares an error type with the attributes of Geo Engine
//! and translates them into the attributes of `snafu` and of the derive of `ClassifiedError`.
//!
//! It only rewrites attributes and passes all other tokens through with their spans, so that
//! errors of `snafu` and of the derive point at the code of the user.

use proc_macro2::{Span, TokenStream, TokenTree};
use quote::{quote, quote_spanned};
use syn::{
    Attribute, Data, DeriveInput, Fields, Ident, LitBool, LitStr, Meta, Token, Visibility,
    parse::{Parse, ParseStream, Parser},
    spanned::Spanned,
};

/// The attribute of a variant, or of a struct: `#[error(not_found, "Text {name}", name = ...)]`.
const ERROR: &str = "error";
/// The attribute of a source field: `#[source]`, `#[source(false)]`, `#[source(from(T, f))]`.
const SOURCE: &str = "source";

/// Expands `#[classified_error(...)]` on an enum or a struct.
pub fn classified_error(arguments: TokenStream, item: TokenStream) -> syn::Result<TokenStream> {
    let arguments: TypeArguments = syn::parse2(arguments)?;
    let mut input: DeriveInput = syn::parse2(item)?;

    reject_foreign_attributes(&input.attrs)?;
    match &mut input.data {
        Data::Enum(data) => {
            if let Some(attr) = find(&input.attrs, ERROR) {
                return Err(syn::Error::new(
                    attr.path().span(),
                    "on an enum, `#[error(...)]` belongs on each variant",
                ));
            }
            let mut errors = Vec::new();
            for variant in &mut data.variants {
                let translated = reject_foreign_attributes(&variant.attrs)
                    .and_then(|()| translate_error(&mut variant.attrs, &variant.ident))
                    .and_then(|()| translate_fields(&mut variant.fields));
                if let Err(error) = translated {
                    errors.push(error);
                }
            }
            combine(errors)?;
        }
        Data::Struct(data) => {
            translate_error(&mut input.attrs, &input.ident)?;
            translate_fields(&mut data.fields)?;
        }
        Data::Union(_) => {
            return Err(syn::Error::new(
                input.ident.span(),
                "`#[classified_error]` is for enums and structs",
            ));
        }
    }

    let derives = arguments.derives();
    let snafu = arguments.snafu(&input.data)?;
    let strict = arguments
        .strict
        .map(|span| quote_spanned!(span=> #[classify(strict)]));
    Ok(quote! {
        #derives
        #snafu
        #strict
        #input
    })
}

/// The item without the attributes of `#[classified_error]`, so that a rejected item reports only
/// the error of the macro and not also unknown attributes.
pub fn without_attributes(item: TokenStream) -> TokenStream {
    let Ok(mut input) = syn::parse2::<DeriveInput>(item.clone()) else {
        return item;
    };
    let ours = |attr: &Attribute| {
        [ERROR, SOURCE, "snafu", "classify"]
            .iter()
            .any(|name| attr.path().is_ident(name))
    };
    input.attrs.retain(|attr| !ours(attr));
    let fields: Vec<&mut Fields> = match &mut input.data {
        Data::Enum(data) => {
            let mut fields = Vec::with_capacity(data.variants.len());
            for variant in &mut data.variants {
                variant.attrs.retain(|attr| !ours(attr));
                fields.push(&mut variant.fields);
            }
            fields
        }
        Data::Struct(data) => vec![&mut data.fields],
        Data::Union(_) => Vec::new(),
    };
    for field in fields.into_iter().flat_map(|fields| fields.iter_mut()) {
        field.attrs.retain(|attr| !ours(attr));
    }
    quote!(#input)
}

/// The arguments of `#[classified_error(...)]`.
#[derive(Default)]
struct TypeArguments {
    /// `visibility = pub`; `pub(crate)` if not given
    visibility: Option<Visibility>,
    /// `module` or `module = name`
    module: Option<Module>,
    /// `debug = false` for types with a hand-written `Debug`
    debug: Option<LitBool>,
    /// The span of `strict`, if given.
    strict: Option<Span>,
}

/// The module of the context selectors: `snafu`'s default name, or a given one.
enum Module {
    Default(Ident),
    Named(Ident, Ident),
}

impl Parse for TypeArguments {
    fn parse(input: ParseStream) -> syn::Result<Self> {
        let mut arguments = TypeArguments::default();
        while !input.is_empty() {
            let key: Ident = input.parse()?;
            match key.to_string().as_str() {
                "visibility" => {
                    input.parse::<Token![=]>()?;
                    set(&mut arguments.visibility, &key, input.parse()?)?;
                }
                "module" => {
                    let module = if input.peek(Token![=]) {
                        input.parse::<Token![=]>()?;
                        Module::Named(key.clone(), input.parse()?)
                    } else {
                        Module::Default(key.clone())
                    };
                    set(&mut arguments.module, &key, module)?;
                }
                "debug" => {
                    input.parse::<Token![=]>()?;
                    set(&mut arguments.debug, &key, input.parse()?)?;
                }
                "strict" => set(&mut arguments.strict, &key, key.span())?,
                _ => {
                    return Err(syn::Error::new(
                        key.span(),
                        format!(
                            "unknown argument `{key}`; expected `visibility = ...`, `module`, \
                             `module = name`, `debug = false` or `strict`"
                        ),
                    ));
                }
            }
            if !input.is_empty() {
                input.parse::<Token![,]>()?;
            }
        }
        Ok(arguments)
    }
}

impl TypeArguments {
    fn derives(&self) -> TokenStream {
        let debug = self
            .debug
            .as_ref()
            .is_none_or(LitBool::value)
            .then(|| quote!(::core::fmt::Debug,));
        quote!(#[derive(#debug ::snafu::Snafu, ::geoengine_error::ClassifiedError)])
    }

    /// The `snafu` attribute of the type. The context selectors of an enum are named like their
    /// variants; the one of a struct gets the suffix `Context` (`ParseError` has `ParseContext`),
    /// since without a suffix it could be named like the struct. `snafu` drops a trailing `Error`
    /// of the name before it appends the suffix, so the suffix `Error` would name the selector
    /// like the struct again.
    fn snafu(&self, data: &Data) -> syn::Result<TokenStream> {
        let visibility = match &self.visibility {
            Some(visibility) => quote!(#visibility),
            None => quote!(pub(crate)),
        };
        if !matches!(data, Data::Enum(_)) {
            if let Some(Module::Default(key) | Module::Named(key, _)) = &self.module {
                return Err(syn::Error::new(
                    key.span(),
                    "`module` is for enums; a struct has one context selector",
                ));
            }
            return Ok(quote!(#[snafu(visibility(#visibility), context(suffix(Context)))]));
        }
        let module = self.module.as_ref().map(|module| match module {
            Module::Default(key) => quote!(, #key),
            Module::Named(key, name) => quote!(, #key(#name)),
        });
        Ok(quote!(#[snafu(visibility(#visibility), context(suffix(false)) #module)]))
    }
}

fn set<T>(slot: &mut Option<T>, key: &Ident, value: T) -> syn::Result<()> {
    if slot.replace(value).is_some() {
        return Err(syn::Error::new(key.span(), format!("duplicate `{key}`")));
    }
    Ok(())
}

/// Rejects the attributes that `#[classified_error]` generates, so that a type is declared in
/// one way only.
fn reject_foreign_attributes(attrs: &[Attribute]) -> syn::Result<()> {
    for attr in attrs {
        let replacement = if attr.path().is_ident("snafu") {
            "`#[classified_error(...)]` on the type, `#[error(...)]` and `#[source]`"
        } else if attr.path().is_ident("classify") {
            "`#[error(...)]`, or `#[classified_error(strict)]` on the type"
        } else {
            continue;
        };
        return Err(syn::Error::new(
            attr.path().span(),
            format!("`#[classified_error]` generates this attribute; use {replacement} instead"),
        ));
    }
    Ok(())
}

fn find<'a>(attrs: &'a [Attribute], name: &str) -> Option<&'a Attribute> {
    attrs.iter().find(|attr| attr.path().is_ident(name))
}

/// Replaces the `#[error(...)]` attribute of a variant or a struct by `#[classify(...)]` and
/// `#[snafu(...)]`.
fn translate_error(attrs: &mut Vec<Attribute>, name: &Ident) -> syn::Result<()> {
    let mut positions = attrs
        .iter()
        .enumerate()
        .filter(|(_, attr)| attr.path().is_ident(ERROR))
        .map(|(position, _)| position);
    let Some(position) = positions.next() else {
        return Err(syn::Error::new(
            name.span(),
            format!(
                "`{name}` has no `#[error(...)]`; give its classification and its text, e.g. \
                 `#[error(not_found, \"Dataset '{{name}}' does not exist\")]`"
            ),
        ));
    };
    if let Some(duplicate) = positions.next() {
        return Err(syn::Error::new(
            attrs[duplicate].path().span(),
            format!("`{name}` has more than one `#[error(...)]`"),
        ));
    }
    let error = ErrorAttribute::parse(&attrs[position])?;
    attrs.splice(position..=position, error.translate()?);
    Ok(())
}

/// The parts of `#[error(<classification>, <flags>, "text", <format arguments>)]`.
struct ErrorAttribute {
    /// The span of `error`, for the generated attributes.
    span: Span,
    /// The entries of the classification, the grammar of `#[classify(...)]`.
    classification: Vec<TokenStream>,
    /// `transparent`
    transparent: Option<Ident>,
    /// `no_context`
    no_context: Option<Ident>,
    /// The text and its format arguments, starting at the first string literal.
    display: Option<TokenStream>,
}

impl ErrorAttribute {
    fn parse(attr: &Attribute) -> syn::Result<Self> {
        let span = attr.path().span();
        let Meta::List(list) = &attr.meta else {
            return Err(syn::Error::new(
                span,
                "`#[error(...)]` needs a classification, e.g. `#[error(not_found, \"...\")]`",
            ));
        };
        let mut error = ErrorAttribute {
            span,
            classification: Vec::new(),
            transparent: None,
            no_context: None,
            display: None,
        };
        let mut entries = split_entries(list.tokens.clone()).into_iter();
        for entry in entries.by_ref() {
            if is_string_literal(&entry) {
                error.display = Some(entry);
                break;
            }
            match single_ident(&entry) {
                Some(flag) if flag == "transparent" => {
                    set(&mut error.transparent, &flag, flag.clone())?;
                }
                Some(flag) if flag == "no_context" => {
                    set(&mut error.no_context, &flag, flag.clone())?;
                }
                _ => {
                    check_classification_entry(&entry)?;
                    error.classification.push(entry);
                }
            }
        }
        if let Some(display) = &mut error.display {
            for entry in entries {
                display.extend(quote!(,));
                display.extend(entry);
            }
        }
        Ok(error)
    }

    fn translate(self) -> syn::Result<Vec<Attribute>> {
        let ErrorAttribute {
            span,
            mut classification,
            transparent,
            no_context,
            display,
        } = self;
        if classification.is_empty() {
            match &transparent {
                Some(transparent) => {
                    classification.push(quote_spanned!(transparent.span()=> wrapping));
                }
                None => {
                    return Err(syn::Error::new(
                        span,
                        "`#[error(...)]` starts with the classification, e.g. \
                         `#[error(not_found, \"...\")]`, or is `#[error(transparent)]`",
                    ));
                }
            }
        }
        let mut snafu = Vec::new();
        if let Some(transparent) = transparent {
            snafu.push(quote!(#transparent));
        }
        if let Some(no_context) = no_context {
            snafu.push(quote_spanned!(no_context.span()=> context(false)));
        }
        if let Some(display) = display {
            let display_ident = Ident::new("display", span);
            snafu.push(quote!(#display_ident(#display)));
        }

        let classify = Ident::new("classify", span);
        let mut attributes = vec![attribute(
            quote_spanned!(span=> #[#classify(#(#classification),*)]),
        )?];
        if !snafu.is_empty() {
            let snafu_ident = Ident::new("snafu", span);
            attributes.push(attribute(
                quote_spanned!(span=> #[#snafu_ident(#(#snafu),*)]),
            )?);
        }
        Ok(attributes)
    }
}

/// Replaces `#[source...]` on fields by `#[snafu(source...)]`.
fn translate_fields(fields: &mut Fields) -> syn::Result<()> {
    for field in fields.iter_mut() {
        reject_foreign_attributes(&field.attrs)?;
        for attr in &mut field.attrs {
            if !attr.path().is_ident(SOURCE) {
                continue;
            }
            let span = attr.path().span();
            let source = match &attr.meta {
                Meta::Path(path) => quote!(#path),
                Meta::List(list) => {
                    let path = &list.path;
                    let tokens = &list.tokens;
                    quote!(#path(#tokens))
                }
                Meta::NameValue(_) => {
                    return Err(syn::Error::new(
                        span,
                        "expected `#[source]`, `#[source(false)]` or `#[source(from(Type, function))]`",
                    ));
                }
            };
            let snafu = Ident::new("snafu", span);
            *attr = attribute(quote_spanned!(span=> #[#snafu(#source)]))?;
        }
    }
    Ok(())
}

/// Splits the tokens of an attribute at its top-level commas.
fn split_entries(tokens: TokenStream) -> Vec<TokenStream> {
    let mut entries = Vec::new();
    let mut entry = TokenStream::new();
    for token in tokens {
        match &token {
            TokenTree::Punct(punct) if punct.as_char() == ',' => {
                entries.push(std::mem::take(&mut entry));
            }
            _ => entry.extend([token]),
        }
    }
    if !entry.is_empty() {
        entries.push(entry);
    }
    entries
}

fn is_string_literal(entry: &TokenStream) -> bool {
    syn::parse2::<LitStr>(entry.clone()).is_ok()
}

/// Rejects a text that is not a string literal, which would otherwise be read as an entry of the
/// classification.
fn check_classification_entry(entry: &TokenStream) -> syn::Result<()> {
    let text = entry.clone().into_iter().find(|token| match token {
        TokenTree::Literal(_) => true,
        TokenTree::Punct(punct) => punct.as_char() == '!',
        TokenTree::Group(_) | TokenTree::Ident(_) => false,
    });
    match text {
        Some(token) => Err(syn::Error::new(
            token.span(),
            "the text of `#[error(...)]` must be a string literal, followed by its format \
             arguments",
        )),
        None => Ok(()),
    }
}

fn single_ident(entry: &TokenStream) -> Option<Ident> {
    let mut tokens = entry.clone().into_iter();
    match (tokens.next(), tokens.next()) {
        (Some(TokenTree::Ident(ident)), None) => Some(ident),
        _ => None,
    }
}

fn attribute(tokens: TokenStream) -> syn::Result<Attribute> {
    let mut attributes = Attribute::parse_outer.parse2(tokens)?;
    Ok(attributes.remove(0))
}

fn combine(errors: Vec<syn::Error>) -> syn::Result<()> {
    let mut errors = errors.into_iter();
    let Some(mut combined) = errors.next() else {
        return Ok(());
    };
    for error in errors {
        combined.combine(error);
    }
    Err(combined)
}

#[cfg(test)]
mod tests {
    use super::*;
    use pretty_assertions::assert_str_eq;

    fn translate(arguments: TokenStream, item: TokenStream) -> String {
        let tokens = classified_error(arguments, item).expect("the test input should translate");
        prettyplease::unparse(&syn::parse_quote!(#tokens))
    }

    fn translate_error(arguments: TokenStream, item: TokenStream) -> String {
        classified_error(arguments, item)
            .expect_err("the test input should be rejected")
            .to_string()
    }

    #[test]
    fn it_translates_an_enum_with_the_defaults() {
        let translated = translate(
            quote!(),
            quote! {
                /// The errors.
                #[derive(Clone)]
                pub enum Error {
                    /// A dataset that does not exist.
                    #[error(not_found, "Dataset '{name}' does not exist")]
                    UnknownDataset { name: String },
                    #[error(internal, transient, "Timed out after {s} s", s = millis / 1000)]
                    Timeout { millis: u64 },
                    #[error(transparent)]
                    Inner { source: InnerError },
                    #[error(label, transparent)]
                    Labeled { source: InnerError },
                    #[error(wrapping, no_context, "Database error")]
                    Db { source: DbError },
                    #[error(internal)]
                    WithoutText,
                }
            },
        );
        assert_str_eq!(
            translated,
            r#"#[derive(::core::fmt::Debug, ::snafu::Snafu, ::geoengine_error::ClassifiedError)]
#[snafu(visibility(pub(crate)), context(suffix(false)))]
/// The errors.
#[derive(Clone)]
pub enum Error {
    /// A dataset that does not exist.
    #[classify(not_found)]
    #[snafu(display("Dataset '{name}' does not exist"))]
    UnknownDataset { name: String },
    #[classify(internal, transient)]
    #[snafu(display("Timed out after {s} s", s = millis/1000))]
    Timeout { millis: u64 },
    #[classify(wrapping)]
    #[snafu(transparent)]
    Inner { source: InnerError },
    #[classify(label)]
    #[snafu(transparent)]
    Labeled { source: InnerError },
    #[classify(wrapping)]
    #[snafu(context(false), display("Database error"))]
    Db { source: DbError },
    #[classify(internal)]
    WithoutText,
}
"#
        );
    }

    #[test]
    fn it_passes_the_classification_through_unchanged() {
        let translated = translate(
            quote!(),
            quote! {
                enum Error {
                    #[error(wrapping, recover(crate::Error, Other), fallback(internal), "Boxed")]
                    Boxed { source: Box<dyn ErrorSource> },
                    #[error(with = level_of(kind), "Kind {kind:?}")]
                    Kind { kind: ErrorKind },
                }
            },
        );
        assert_str_eq!(
            translated,
            r#"#[derive(::core::fmt::Debug, ::snafu::Snafu, ::geoengine_error::ClassifiedError)]
#[snafu(visibility(pub(crate)), context(suffix(false)))]
enum Error {
    #[classify(wrapping, recover(crate::Error, Other), fallback(internal))]
    #[snafu(display("Boxed"))]
    Boxed { source: Box<dyn ErrorSource> },
    #[classify(with = level_of(kind))]
    #[snafu(display("Kind {kind:?}"))]
    Kind { kind: ErrorKind },
}
"#
        );
    }

    #[test]
    fn it_translates_source_attributes_of_fields() {
        let translated = translate(
            quote!(),
            quote! {
                enum Error {
                    #[error(wrapping, "Cannot load the model")]
                    LoadModel {
                        #[source(from(OrtError, Box::new))]
                        source: Box<OrtError>,
                    },
                    #[error(external, "Cannot open the file")]
                    OpenFile {
                        #[source]
                        cause: std::io::Error,
                        #[serde(skip)]
                        path: PathBuf,
                    },
                    #[error(invalid_input, "Not a source")]
                    NotASource {
                        #[source(false)]
                        source: String,
                    },
                }
            },
        );
        assert_str_eq!(
            translated,
            r#"#[derive(::core::fmt::Debug, ::snafu::Snafu, ::geoengine_error::ClassifiedError)]
#[snafu(visibility(pub(crate)), context(suffix(false)))]
enum Error {
    #[classify(wrapping)]
    #[snafu(display("Cannot load the model"))]
    LoadModel { #[snafu(source(from(OrtError, Box::new)))] source: Box<OrtError> },
    #[classify(external)]
    #[snafu(display("Cannot open the file"))]
    OpenFile { #[snafu(source)] cause: std::io::Error, #[serde(skip)] path: PathBuf },
    #[classify(invalid_input)]
    #[snafu(display("Not a source"))]
    NotASource { #[snafu(source(false))] source: String },
}
"#
        );
    }

    #[test]
    fn it_translates_the_arguments_and_a_struct() {
        let translated = translate(
            quote!(visibility = pub, debug = false, strict),
            quote! {
                #[error(internal, public_message, "Something internal happened")]
                pub struct InternalError;
            },
        );
        assert_str_eq!(
            translated,
            r#"#[derive(::snafu::Snafu, ::geoengine_error::ClassifiedError)]
#[snafu(visibility(pub), context(suffix(Context)))]
#[classify(strict)]
#[classify(internal, public_message)]
#[snafu(display("Something internal happened"))]
pub struct InternalError;
"#
        );

        let translated = translate(
            quote!(module, visibility = pub(super)),
            quote! {
                enum Error {}
            },
        );
        assert_str_eq!(
            translated,
            r"#[derive(::core::fmt::Debug, ::snafu::Snafu, ::geoengine_error::ClassifiedError)]
#[snafu(visibility(pub(super)), context(suffix(false)), module)]
enum Error {}
"
        );
    }

    fn assert_rejected<const N: usize>(cases: [(TokenStream, TokenStream, &str); N]) {
        for (arguments, item, expected) in cases {
            let error = translate_error(arguments, item.clone());
            assert!(
                error.contains(expected),
                "expected `{expected}` for `{item}`, got `{error}`"
            );
        }
    }

    #[test]
    fn it_rejects_misused_type_arguments() {
        assert_rejected([
            (
                quote!(suffix = Snafu),
                quote!(
                    enum Error {}
                ),
                "unknown argument `suffix`",
            ),
            (
                quote!(debug = false, debug = true),
                quote!(
                    enum Error {}
                ),
                "duplicate `debug`",
            ),
            (
                quote!(module = selectors),
                quote!(
                    #[error(internal, "Text")]
                    struct Error;
                ),
                "`module` is for enums",
            ),
            (
                quote!(),
                quote!(
                    #[error(internal, "Text")]
                    enum Error {}
                ),
                "on an enum, `#[error(...)]` belongs on each variant",
            ),
            (
                quote!(),
                quote!(
                    struct Error {
                        source: InnerError,
                    }
                ),
                "`Error` has no `#[error(...)]`",
            ),
        ]);
    }

    #[test]
    fn it_rejects_misused_variant_attributes() {
        assert_rejected([
            (
                quote!(),
                quote!(
                    enum Error {
                        Unclassified,
                    }
                ),
                "`Unclassified` has no `#[error(...)]`",
            ),
            (
                quote!(),
                quote!(
                    enum Error {
                        #[error]
                        Bare,
                    }
                ),
                "`#[error(...)]` needs a classification",
            ),
            (
                quote!(),
                quote!(
                    enum Error {
                        #[error("Text only")]
                        TextOnly,
                    }
                ),
                "`#[error(...)]` starts with the classification",
            ),
            (
                quote!(),
                quote!(
                    enum Error {
                        #[error(internal, format!("{}", 1))]
                        NotALiteral,
                    }
                ),
                "must be a string literal",
            ),
            (
                quote!(),
                quote!(
                    enum Error {
                        #[error(internal, "One")]
                        #[error(internal, "Two")]
                        Twice,
                    }
                ),
                "`Twice` has more than one `#[error(...)]`",
            ),
            (
                quote!(),
                quote!(
                    enum Error {
                        #[error(transparent, transparent)]
                        Inner { source: E },
                    }
                ),
                "duplicate `transparent`",
            ),
            (
                quote!(),
                quote!(
                    enum Error {
                        #[snafu(display("Old"))]
                        #[error(internal)]
                        Old,
                    }
                ),
                "`#[classified_error]` generates this attribute",
            ),
            (
                quote!(),
                quote!(
                    enum Error {
                        #[error(wrapping)]
                        Field {
                            #[source = "x"]
                            source: E,
                        },
                    }
                ),
                "expected `#[source]`",
            ),
        ]);
    }
}
