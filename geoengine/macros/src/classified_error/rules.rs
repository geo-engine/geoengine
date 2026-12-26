//! The `snafu` attributes of a variant, as far as the derive needs them: the source field, and
//! the rules of `geoengine/AGENTS.md` that `#[classify(strict)]` checks.

use proc_macro2::{Span, TokenStream, TokenTree};
use syn::ext::IdentExt;
use syn::{
    Attribute, Expr, ExprLit, Field, Fields, Ident, Lit, LitStr, Meta, Token,
    punctuated::Punctuated,
};

/// The `snafu` attributes of a variant or a struct.
#[derive(Debug, Default)]
pub struct SnafuAttributes {
    /// The format string and the arguments of `display(...)`.
    pub display: Option<Display>,
    /// `transparent`, i.e. `#[snafu(transparent)]`
    pub transparent: bool,
    /// The span of `context(false)`.
    pub context_false: Option<Span>,
}

/// The arguments of `#[snafu(display(...))]`.
#[derive(Debug)]
pub struct Display {
    /// The format string, if `display` starts with one.
    pub format: Option<LitStr>,
    /// The tokens of the remaining arguments.
    pub arguments: Vec<TokenStream>,
    /// The span of `display`.
    pub span: Span,
}

impl SnafuAttributes {
    /// Collects the `snafu` attributes of a variant or a struct.
    pub fn collect(attrs: &[Attribute]) -> syn::Result<Self> {
        let mut collected = Self::default();
        for attr in attrs.iter().filter(|attr| attr.path().is_ident("snafu")) {
            let metas = attr.parse_args_with(Punctuated::<Meta, Token![,]>::parse_terminated)?;
            for meta in metas {
                collected.add(&meta)?;
            }
        }
        Ok(collected)
    }

    fn add(&mut self, meta: &Meta) -> syn::Result<()> {
        if meta.path().is_ident("transparent") {
            self.transparent = true;
        }
        let Meta::List(list) = meta else {
            return Ok(());
        };
        if list.path.is_ident("display") {
            let arguments =
                list.parse_args_with(Punctuated::<Expr, Token![,]>::parse_terminated)?;
            let mut arguments = arguments.into_iter();
            let format = match arguments.next() {
                Some(Expr::Lit(ExprLit {
                    lit: Lit::Str(format),
                    ..
                })) => Some(format),
                Some(_) | None => None,
            };
            self.display = Some(Display {
                format,
                arguments: arguments.map(quote::ToTokens::into_token_stream).collect(),
                span: list.path.require_ident()?.span(),
            });
        } else if list.path.is_ident("context") && list.tokens.to_string() == "false" {
            self.context_false = Some(list.path.require_ident()?.span());
        }
        Ok(())
    }

    /// Checks the rules of `geoengine/AGENTS.md` for the display text of `name`, whose source
    /// field (see [`source_field`]) is `source`.
    pub fn check_rules(&self, name: &Ident, source: Option<&Ident>) -> syn::Result<()> {
        if let Some(span) = self.context_false {
            return Err(syn::Error::new(
                span,
                format!(
                    "`{name}`: no `#[snafu(context(false))]`; add context with `.context(...)` at the call site"
                ),
            ));
        }
        if self.transparent {
            return Ok(());
        }
        let Some(display) = &self.display else {
            return Err(syn::Error::new(
                name.span(),
                format!(
                    "`{name}` has no `#[snafu(display(...))]`; every variant describes its own level"
                ),
            ));
        };
        if source.is_some_and(|source| display.embeds(source)) {
            let span = display.format.as_ref().map_or(display.span, LitStr::span);
            return Err(syn::Error::new(
                span,
                format!(
                    "the display text of `{name}` must not embed its source; the report assembles the chain"
                ),
            ));
        }
        Ok(())
    }
}

impl Display {
    /// Whether the display text embeds the field `source`, as a placeholder (`{source}`) or in
    /// an argument.
    fn embeds(&self, source: &Ident) -> bool {
        let source = source.unraw().to_string();
        let in_format = self
            .format
            .as_ref()
            .is_some_and(|format| format_names(&format.value(), &source));
        in_format
            || self
                .arguments
                .iter()
                .any(|argument| mentions(argument, &source))
    }
}

/// Whether a format string has a placeholder named `field`, e.g. `{source}` or `{source:?}`.
fn format_names(format: &str, field: &str) -> bool {
    let mut rest = format;
    while let Some(start) = rest.find('{') {
        let after = &rest[start + 1..];
        if let Some(escaped) = after.strip_prefix('{') {
            rest = escaped;
            continue;
        }
        let end = after.find('}').unwrap_or(after.len());
        let placeholder = &after[..end];
        let name = placeholder.split(':').next().unwrap_or_default().trim();
        if name == field {
            return true;
        }
        rest = &after[end..];
    }
    false
}

/// Whether the tokens of a format argument mention `field`.
fn mentions(tokens: &TokenStream, field: &str) -> bool {
    tokens.clone().into_iter().any(|token| match token {
        TokenTree::Ident(ident) => ident.unraw() == field,
        TokenTree::Group(group) => mentions(&group.stream(), field),
        TokenTree::Punct(_) | TokenTree::Literal(_) => false,
    })
}

/// The source field of a variant or struct by `snafu`'s convention: a field marked with
/// `#[snafu(source)]`, or else the field named `source`, unless it is marked with
/// `#[snafu(source(false))]`.
pub fn source_field(fields: &Fields) -> syn::Result<Option<&Ident>> {
    let mut named_source = None;
    for field in fields {
        let Some(ident) = &field.ident else {
            continue;
        };
        match source_marker(field)? {
            Some(SourceMarker::Source) => return Ok(Some(ident)),
            None if ident == "source" => named_source = Some(ident),
            Some(SourceMarker::NotSource) | None => {}
        }
    }
    Ok(named_source)
}

/// An explicit `#[snafu(source...)]` marker on a field.
enum SourceMarker {
    /// `#[snafu(source)]` or `#[snafu(source(from(...)))]`
    Source,
    /// `#[snafu(source(false))]`
    NotSource,
}

fn source_marker(field: &Field) -> syn::Result<Option<SourceMarker>> {
    let mut marker = None;
    for attr in field
        .attrs
        .iter()
        .filter(|attr| attr.path().is_ident("snafu"))
    {
        let metas = attr.parse_args_with(Punctuated::<Meta, Token![,]>::parse_terminated)?;
        for meta in metas.iter().filter(|meta| meta.path().is_ident("source")) {
            marker = Some(match meta {
                Meta::List(list) if list.tokens.to_string() == "false" => SourceMarker::NotSource,
                Meta::Path(_) | Meta::List(_) | Meta::NameValue(_) => SourceMarker::Source,
            });
        }
    }
    Ok(marker)
}

#[cfg(test)]
mod tests {
    use super::*;
    use syn::{Variant, parse_quote};

    fn check(variant: &Variant) -> Result<(), String> {
        let source = source_field(&variant.fields).map_err(|error| error.to_string())?;
        SnafuAttributes::collect(&variant.attrs)
            .and_then(|attributes| attributes.check_rules(&variant.ident, source))
            .map_err(|error| error.to_string())
    }

    #[test]
    fn it_accepts_a_display_text_of_its_own_level() {
        let variant: Variant = parse_quote! {
            #[snafu(display("Dataset {name} does not exist: {}", name.len()))]
            UnknownDataset { name: String, source: std::io::Error }
        };

        assert_eq!(check(&variant), Ok(()));
    }

    #[test]
    fn it_accepts_transparent_variants() {
        let variant: Variant = parse_quote! {
            #[snafu(transparent)]
            DataType { source: Error }
        };

        assert_eq!(check(&variant), Ok(()));
    }

    #[test]
    fn it_requires_a_display_text() {
        let variant: Variant = parse_quote! {
            #[snafu(visibility(pub))]
            Missing { source: Error }
        };

        assert_eq!(
            check(&variant),
            Err(
                "`Missing` has no `#[snafu(display(...))]`; every variant describes its own level"
                    .to_string()
            )
        );
    }

    #[test]
    fn it_rejects_embedded_sources() {
        let named: Variant = parse_quote! {
            #[snafu(display("Could not load: {source:?}"))]
            Named { source: Error }
        };
        let positional: Variant = parse_quote! {
            #[snafu(display("Could not load: {}", source))]
            Positional { source: Error }
        };
        let escaped: Variant = parse_quote! {
            #[snafu(display("Use {{source}} in the template"))]
            Escaped { source: Error }
        };

        let expected = |name: &str| {
            Err(format!(
                "the display text of `{name}` must not embed its source; the report assembles the chain"
            ))
        };
        assert_eq!(check(&named), expected("Named"));
        assert_eq!(check(&positional), expected("Positional"));
        assert_eq!(check(&escaped), Ok(()));
    }

    #[test]
    fn it_rejects_an_embedded_source_field_of_another_name() {
        let marked: Variant = parse_quote! {
            #[snafu(display("Could not load: {cause}"))]
            Marked { #[snafu(source)] cause: Error }
        };
        let not_a_source: Variant = parse_quote! {
            #[snafu(display("Could not load {source}"))]
            NotASource { #[snafu(source(false))] source: String }
        };

        assert_eq!(
            check(&marked),
            Err("the display text of `Marked` must not embed its source; the report assembles the chain".to_string())
        );
        assert_eq!(check(&not_a_source), Ok(()));
    }

    #[test]
    fn it_rejects_context_false() {
        let variant: Variant = parse_quote! {
            #[snafu(context(false), display("IO error"))]
            Io { source: std::io::Error }
        };

        assert_eq!(
            check(&variant),
            Err("`Io`: no `#[snafu(context(false))]`; add context with `.context(...)` at the call site".to_string())
        );
    }

    #[test]
    fn it_finds_the_source_field_by_the_conventions_of_snafu() {
        let named: Variant = parse_quote!(V {
            name: String,
            source: Error
        });
        let marked: Variant = parse_quote!(V {
            #[snafu(source)]
            cause: Error,
            name: String
        });
        let excluded: Variant = parse_quote!(V {
            #[snafu(source(false))]
            source: String
        });
        let none: Variant = parse_quote!(V { name: String });

        let source = |variant: &Variant| {
            source_field(&variant.fields)
                .expect("the fields should parse")
                .map(ToString::to_string)
        };
        assert_eq!(source(&named), Some("source".to_string()));
        assert_eq!(source(&marked), Some("cause".to_string()));
        assert_eq!(source(&excluded), None);
        assert_eq!(source(&none), None);
    }
}
