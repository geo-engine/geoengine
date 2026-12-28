//! Parsing of the `#[classify(...)]` attribute into typed structures.
//!
//! Parsing happens in two steps: [`Entry`] is the syntax of one comma-separated entry, and
//! [`Classify`] is the validated meaning of all entries of one attribute.

use proc_macro2::Span;
use syn::{
    Attribute, Ident, Path, Token, Type, parenthesized,
    parse::{Parse, ParseStream},
    punctuated::Punctuated,
    spanned::Spanned,
};

/// The name of the helper attribute.
pub const ATTRIBUTE: &str = "classify";

/// The `ErrorKind` of a classification, named as the
/// constructor of `Classification`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Kind {
    InvalidInput,
    NotFound,
    Unauthenticated,
    PermissionDenied,
    Conflict,
    External,
    Internal,
    Cancelled,
}

impl Kind {
    const ALL: [Kind; 8] = [
        Kind::InvalidInput,
        Kind::NotFound,
        Kind::Unauthenticated,
        Kind::PermissionDenied,
        Kind::Conflict,
        Kind::External,
        Kind::Internal,
        Kind::Cancelled,
    ];

    /// The name in the attribute, which is also the name of the constructor of `Classification`.
    pub fn name(self) -> &'static str {
        match self {
            Kind::InvalidInput => "invalid_input",
            Kind::NotFound => "not_found",
            Kind::Unauthenticated => "unauthenticated",
            Kind::PermissionDenied => "permission_denied",
            Kind::Conflict => "conflict",
            Kind::External => "external",
            Kind::Internal => "internal",
            Kind::Cancelled => "cancelled",
        }
    }

    fn from_ident(ident: &Ident) -> Option<Self> {
        Self::ALL.into_iter().find(|kind| ident == kind.name())
    }
}

/// A builder method of `Classification` that adjusts the defaults of a kind.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Modifier {
    /// `transient` → `.transient()`
    Transient,
    /// `internal_message` → `.internal_message()`
    InternalMessage,
    /// `public_message` → `.public_message()`
    PublicMessage,
    /// `transience = path` → `.with_transience(path(source))`
    Transience(Path),
}

impl Modifier {
    fn from_ident(ident: &Ident) -> Option<Self> {
        match ident.to_string().as_str() {
            "transient" => Some(Modifier::Transient),
            "internal_message" => Some(Modifier::InternalMessage),
            "public_message" => Some(Modifier::PublicMessage),
            _ => None,
        }
    }

    /// Whether the modifier needs the source field of the variant.
    pub fn needs_source(&self) -> bool {
        matches!(self, Modifier::Transience(_))
    }
}

/// A `Classification`: a kind and its modifiers, in the order in which they are written.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ClassificationSpec {
    pub kind: Kind,
    pub modifiers: Vec<Modifier>,
}

/// How a classified source is kept below a level with a meaning of its own.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Relation {
    /// `caused_by` → `Classification::caused_by`
    CausedBy,
    /// `embedding` → `Classification::embedding`
    Embedding,
}

/// How a level delegates its classification to its source.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Delegation {
    /// `wrapping` → `ErrorLevel::wrapping`
    Wrapping,
    /// `label` → `ErrorLevel::label`: wrapping, and the display text is only a label of the
    /// category of the source
    Label,
}

impl Delegation {
    /// The name in the attribute.
    pub fn name(self) -> &'static str {
        match self {
            Delegation::Wrapping => "wrapping",
            Delegation::Label => "label",
        }
    }

    fn from_ident(ident: &Ident) -> Option<Self> {
        [Delegation::Wrapping, Delegation::Label]
            .into_iter()
            .find(|delegation| ident == delegation.name())
    }
}

/// How the classified error behind a boxed source is recovered.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Recovery {
    /// `recover(T1, T2)` → `recover_classified::<T1>(..).or_else(|| recover_classified::<T2>(..))`
    Types(Vec<Type>),
    /// `recover_with = path` → `path(source.as_ref())`
    Function(Path),
}

/// The validated meaning of one `#[classify(...)]` attribute on a variant or a struct.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Classify {
    /// A leaf: `#[classify(not_found)]`.
    Leaf(ClassificationSpec),
    /// A level that delegates to its source: `#[classify(wrapping)]` or
    /// `#[classify(label)]`.
    Wrapping(Delegation),
    /// A level that delegates to a boxed source if it can be recovered:
    /// `#[classify(wrapping, recover(T), fallback(internal))]`.
    WrappingRecovered {
        delegation: Delegation,
        recovery: Recovery,
        fallback: ClassificationSpec,
    },
    /// A level with a meaning of its own over a classified source:
    /// `#[classify(internal, caused_by)]`, optionally with `recover(...)`/`recover_with`.
    Related {
        classification: ClassificationSpec,
        relation: Relation,
        recovery: Option<Recovery>,
    },
    /// The escape hatch: `#[classify(with = path)]` calls `path(source)`,
    /// `#[classify(with = path(a, b))]` calls `path(a, b)` with the fields `a` and `b`.
    With {
        function: Path,
        arguments: Option<Vec<Ident>>,
    },
}

impl Classify {
    /// Whether the generated code needs the source field of the variant.
    pub fn needs_source(&self) -> bool {
        match self {
            Classify::Leaf(classification) => {
                classification.modifiers.iter().any(Modifier::needs_source)
            }
            Classify::Wrapping(_)
            | Classify::WrappingRecovered { .. }
            | Classify::Related { .. } => true,
            Classify::With { arguments, .. } => arguments.is_none(),
        }
    }
}

/// The arguments of `with = path(a, b)`.
#[derive(Debug, Clone)]
struct WithArguments(Punctuated<Ident, Token![,]>);

/// One comma-separated entry of `#[classify(...)]`.
#[derive(Debug, Clone)]
enum Entry {
    /// A bare word: a kind, a modifier, `wrapping`, `label`, `caused_by`, `embedding` or
    /// `strict`.
    Word(Ident),
    /// `transience = path`
    Transience { key: Ident, function: Path },
    /// `recover(T, ...)`
    Recover {
        key: Ident,
        types: Punctuated<Type, Token![,]>,
    },
    /// `recover_with = path`
    RecoverWith { key: Ident, function: Path },
    /// `fallback(kind, modifiers...)`
    Fallback {
        key: Ident,
        entries: Punctuated<Entry, Token![,]>,
    },
    /// `with = path` or `with = path(a, b)`
    With {
        key: Ident,
        function: Path,
        arguments: Option<WithArguments>,
    },
}

impl Entry {
    fn key(&self) -> &Ident {
        match self {
            Entry::Word(key)
            | Entry::Transience { key, .. }
            | Entry::Recover { key, .. }
            | Entry::RecoverWith { key, .. }
            | Entry::Fallback { key, .. }
            | Entry::With { key, .. } => key,
        }
    }
}

impl Parse for Entry {
    fn parse(input: ParseStream) -> syn::Result<Self> {
        let key = input.call(Ident::parse_any_word)?;
        match key.to_string().as_str() {
            "transience" => {
                input.parse::<Token![=]>()?;
                Ok(Entry::Transience {
                    key,
                    function: input.call(Path::parse_mod_style)?,
                })
            }
            "recover" => {
                let content;
                parenthesized!(content in input);
                let types = content.parse_terminated(Type::parse, Token![,])?;
                if types.is_empty() {
                    return Err(syn::Error::new(
                        key.span(),
                        "`recover(...)` needs at least one error type",
                    ));
                }
                Ok(Entry::Recover { key, types })
            }
            "recover_with" => {
                input.parse::<Token![=]>()?;
                Ok(Entry::RecoverWith {
                    key,
                    function: input.call(Path::parse_mod_style)?,
                })
            }
            "fallback" => {
                let content;
                parenthesized!(content in input);
                Ok(Entry::Fallback {
                    key,
                    entries: content.parse_terminated(Entry::parse, Token![,])?,
                })
            }
            "with" => {
                input.parse::<Token![=]>()?;
                let function = input.call(Path::parse_mod_style)?;
                let arguments = if input.peek(syn::token::Paren) {
                    let content;
                    parenthesized!(content in input);
                    Some(WithArguments(
                        content.parse_terminated(Ident::parse, Token![,])?,
                    ))
                } else {
                    None
                };
                Ok(Entry::With {
                    key,
                    function,
                    arguments,
                })
            }
            _ => {
                if input.peek(Token![=]) || input.peek(syn::token::Paren) {
                    return Err(unknown_entry(&key));
                }
                Ok(Entry::Word(key))
            }
        }
    }
}

/// `Ident::parse_any` without the `ext` import at every call site.
trait ParseAnyWord {
    fn parse_any_word(input: ParseStream) -> syn::Result<Ident>;
}

impl ParseAnyWord for Ident {
    fn parse_any_word(input: ParseStream) -> syn::Result<Ident> {
        syn::ext::IdentExt::parse_any(input)
    }
}

fn unknown_entry(key: &Ident) -> syn::Error {
    let kinds = Kind::ALL.map(Kind::name).join(", ");
    syn::Error::new(
        key.span(),
        format!(
            "unknown `classify` option `{key}`; expected a kind ({kinds}), a modifier \
             (transient, internal_message, public_message, transience = path), wrapping, \
             label, caused_by, embedding, recover(...), recover_with = path, fallback(...) or \
             with = path"
        ),
    )
}

/// The entries of all `#[classify(...)]` attributes of one item, with the span of the first
/// attribute for errors that concern the attribute as a whole.
#[derive(Debug, Clone)]
pub struct Attributes {
    span: Span,
    entries: Vec<Entry>,
}

impl Attributes {
    /// Collects the `#[classify(...)]` attributes of an item; `None` if it has none.
    pub fn collect(attrs: &[Attribute]) -> syn::Result<Option<Self>> {
        let mut collected: Option<Self> = None;
        for attr in attrs.iter().filter(|attr| attr.path().is_ident(ATTRIBUTE)) {
            let entries = attr.parse_args_with(Punctuated::<Entry, Token![,]>::parse_terminated)?;
            match &mut collected {
                Some(attributes) => attributes.entries.extend(entries),
                None => {
                    collected = Some(Self {
                        span: attr.span(),
                        entries: entries.into_iter().collect(),
                    });
                }
            }
        }
        Ok(collected)
    }

    /// Removes the type-level flag `strict` and returns whether it was present.
    pub fn take_strict(&mut self) -> syn::Result<bool> {
        let mut strict = false;
        let mut remaining = Vec::with_capacity(self.entries.len());
        for entry in self.entries.drain(..) {
            match &entry {
                Entry::Word(word) if word == "strict" => {
                    if strict {
                        return Err(syn::Error::new(word.span(), "duplicate `strict`"));
                    }
                    strict = true;
                }
                _ => remaining.push(entry),
            }
        }
        self.entries = remaining;
        Ok(strict)
    }

    /// Whether there are entries left, e.g. after [`Attributes::take_strict`].
    pub fn is_empty(&self) -> bool {
        self.entries.is_empty()
    }

    /// The span of the first entry, or of the attribute if there is none.
    pub fn span(&self) -> Span {
        self.entries
            .first()
            .map_or(self.span, |entry| entry.key().span())
    }

    /// Validates the entries and returns their meaning.
    pub fn into_classify(self) -> syn::Result<Classify> {
        ClassifyBuilder::default().build(self.span, self.entries)
    }
}

/// Collects the entries of one attribute before they are validated as a whole.
#[derive(Default)]
struct ClassifyBuilder {
    kind: Option<(Ident, Kind)>,
    modifiers: Vec<Modifier>,
    wrapping: Option<(Ident, Delegation)>,
    relation: Option<(Ident, Relation)>,
    recovery: Option<(Ident, Recovery)>,
    fallback: Option<(Ident, ClassificationSpec)>,
    with: Option<(Ident, Path, Option<Vec<Ident>>)>,
    first_key: Option<Ident>,
    /// The number of entries, so that `with = ...` can require to be the only one.
    entries: usize,
}

impl ClassifyBuilder {
    fn build(mut self, span: Span, entries: Vec<Entry>) -> syn::Result<Classify> {
        for entry in entries {
            self.add(entry)?;
        }
        self.finish(span)
    }

    fn add(&mut self, entry: Entry) -> syn::Result<()> {
        if self.first_key.is_none() {
            self.first_key = Some(entry.key().clone());
        }
        self.entries += 1;
        match entry {
            Entry::Word(word) => self.add_word(word),
            Entry::Transience { function, .. } => {
                self.modifiers.push(Modifier::Transience(function));
                Ok(())
            }
            Entry::Recover { key, types } => {
                self.set_recovery(key, Recovery::Types(types.into_iter().collect()))
            }
            Entry::RecoverWith { key, function } => {
                self.set_recovery(key, Recovery::Function(function))
            }
            Entry::Fallback { key, entries } => {
                if self.fallback.is_some() {
                    return Err(duplicate(&key));
                }
                let fallback = Self::classification_only(&key, entries.into_iter().collect())?;
                self.fallback = Some((key, fallback));
                Ok(())
            }
            Entry::With {
                key,
                function,
                arguments,
            } => {
                if self.with.is_some() {
                    return Err(duplicate(&key));
                }
                let arguments = arguments.map(|arguments| arguments.0.into_iter().collect());
                self.with = Some((key, function, arguments));
                Ok(())
            }
        }
    }

    fn add_word(&mut self, word: Ident) -> syn::Result<()> {
        if let Some(kind) = Kind::from_ident(&word) {
            if let Some((previous, _)) = &self.kind {
                return Err(syn::Error::new(
                    word.span(),
                    format!("a level has one kind, but `{previous}` is already given"),
                ));
            }
            self.kind = Some((word, kind));
            return Ok(());
        }
        if let Some(modifier) = Modifier::from_ident(&word) {
            self.modifiers.push(modifier);
            return Ok(());
        }
        if let Some(delegation) = Delegation::from_ident(&word) {
            if let Some((previous, _)) = &self.wrapping {
                if *previous == word {
                    return Err(duplicate(&word));
                }
                return Err(syn::Error::new(
                    word.span(),
                    format!(
                        "a level delegates to its source in one way, but `{previous}` is already given"
                    ),
                ));
            }
            self.wrapping = Some((word, delegation));
            return Ok(());
        }
        match word.to_string().as_str() {
            "caused_by" | "embedding" => {
                if let Some((previous, _)) = &self.relation {
                    return Err(syn::Error::new(
                        word.span(),
                        format!(
                            "a level has one relation to its source, but `{previous}` is already given"
                        ),
                    ));
                }
                let relation = if word == "caused_by" {
                    Relation::CausedBy
                } else {
                    Relation::Embedding
                };
                self.relation = Some((word, relation));
                Ok(())
            }
            "strict" => Err(syn::Error::new(
                word.span(),
                "`strict` belongs on the enum or struct, not on a variant",
            )),
            _ => Err(unknown_entry(&word)),
        }
    }

    fn set_recovery(&mut self, key: Ident, recovery: Recovery) -> syn::Result<()> {
        if let Some((previous, _)) = &self.recovery {
            return Err(syn::Error::new(
                key.span(),
                format!("a source is recovered in one way, but `{previous}` is already given"),
            ));
        }
        self.recovery = Some((key, recovery));
        Ok(())
    }

    /// The entries of `fallback(...)`: a kind and modifiers only.
    fn classification_only(key: &Ident, entries: Vec<Entry>) -> syn::Result<ClassificationSpec> {
        let mut builder = ClassifyBuilder::default();
        for entry in entries {
            builder.add(entry)?;
        }
        match builder.finish(key.span())? {
            Classify::Leaf(classification) => Ok(classification),
            Classify::Wrapping(_)
            | Classify::WrappingRecovered { .. }
            | Classify::Related { .. }
            | Classify::With { .. } => Err(syn::Error::new(
                key.span(),
                "`fallback(...)` takes a kind and modifiers only, e.g. `fallback(internal)`",
            )),
        }
    }

    fn finish(self, span: Span) -> syn::Result<Classify> {
        let ClassifyBuilder {
            kind,
            modifiers,
            wrapping,
            relation,
            recovery,
            fallback,
            with,
            first_key,
            entries,
        } = self;

        if let Some((key, function, arguments)) = with {
            if entries > 1 {
                return Err(syn::Error::new(
                    key.span(),
                    "`with = ...` decides the whole classification and takes no other options",
                ));
            }
            return Ok(Classify::With {
                function,
                arguments,
            });
        }

        if let Some((wrapping, delegation)) = wrapping {
            if let Some((kind, _)) = &kind {
                return Err(syn::Error::new(
                    kind.span(),
                    format!(
                        "`{wrapping}` takes the classification of its source; give the \
                         classification for an unrecoverable source with `fallback(...)`"
                    ),
                ));
            }
            if !modifiers.is_empty() {
                return Err(syn::Error::new(
                    wrapping.span(),
                    format!("`{wrapping}` takes no modifiers; give them in `fallback(...)`"),
                ));
            }
            if let Some((relation, _)) = &relation {
                return Err(syn::Error::new(
                    relation.span(),
                    format!("`{wrapping}` cannot be combined with `caused_by` or `embedding`"),
                ));
            }
            return match (recovery, fallback) {
                (None, None) => Ok(Classify::Wrapping(delegation)),
                (Some((_, recovery)), Some((_, fallback))) => Ok(Classify::WrappingRecovered {
                    delegation,
                    recovery,
                    fallback,
                }),
                (Some((key, _)), None) => Err(syn::Error::new(
                    key.span(),
                    format!(
                        "a recovered `{wrapping}` needs `fallback(...)` for a source that cannot \
                         be recovered"
                    ),
                )),
                (None, Some((key, _))) => Err(syn::Error::new(
                    key.span(),
                    "`fallback(...)` is only for `wrapping` or `label` with `recover(...)` \
                     or `recover_with`",
                )),
            };
        }

        if let Some((key, _)) = fallback {
            return Err(syn::Error::new(
                key.span(),
                "`fallback(...)` is only for `wrapping` or `label` with `recover(...)` or \
                 `recover_with`",
            ));
        }

        let Some((_, kind)) = kind else {
            return Err(syn::Error::new(
                first_key.map_or(span, |key| key.span()),
                format!(
                    "missing kind; expected one of {}, or `wrapping`, `label` or `with = path`",
                    Kind::ALL.map(Kind::name).join(", ")
                ),
            ));
        };
        let classification = ClassificationSpec { kind, modifiers };

        match (relation, recovery) {
            (None, None) => Ok(Classify::Leaf(classification)),
            (None, Some((key, _))) => Err(syn::Error::new(
                key.span(),
                "a recovered source needs `wrapping`, `label`, `caused_by` or `embedding`",
            )),
            (Some((_, relation)), recovery) => Ok(Classify::Related {
                classification,
                relation,
                recovery: recovery.map(|(_, recovery)| recovery),
            }),
        }
    }
}

fn duplicate(key: &Ident) -> syn::Error {
    syn::Error::new(key.span(), format!("duplicate `{key}`"))
}

#[cfg(test)]
mod tests {
    use super::*;
    use syn::parse_quote;

    fn parse(attr: Attribute) -> syn::Result<Classify> {
        Attributes::collect(&[attr])?
            .expect("the test attribute should be a `classify` attribute")
            .into_classify()
    }

    fn error(attr: Attribute) -> String {
        parse(attr)
            .expect_err("the test attribute should be rejected")
            .to_string()
    }

    #[test]
    fn it_parses_a_leaf_with_modifiers_in_order() {
        let classify = parse(parse_quote!(#[classify(external, transient, internal_message)]))
            .expect("the attribute should parse");

        assert_eq!(
            classify,
            Classify::Leaf(ClassificationSpec {
                kind: Kind::External,
                modifiers: vec![Modifier::Transient, Modifier::InternalMessage],
            })
        );
    }

    #[test]
    fn it_parses_a_transience_function() {
        let classify = parse(parse_quote!(
            #[classify(external, transience = crate::error::reqwest_transience)]
        ))
        .expect("the attribute should parse");

        assert_eq!(
            classify,
            Classify::Leaf(ClassificationSpec {
                kind: Kind::External,
                modifiers: vec![Modifier::Transience(parse_quote!(
                    crate::error::reqwest_transience
                ))],
            })
        );
        assert!(classify.needs_source());
    }

    #[test]
    fn it_parses_wrapping() {
        assert_eq!(
            parse(parse_quote!(#[classify(wrapping)])).expect("the attribute should parse"),
            Classify::Wrapping(Delegation::Wrapping)
        );
        assert_eq!(
            parse(parse_quote!(#[classify(label)])).expect("the attribute should parse"),
            Classify::Wrapping(Delegation::Label)
        );
    }

    #[test]
    fn it_parses_a_recovered_wrapping_with_its_fallback() {
        let classify = parse(parse_quote!(
            #[classify(wrapping, recover(crate::Error, Other), fallback(permission_denied, internal_message))]
        ))
        .expect("the attribute should parse");

        assert_eq!(
            classify,
            Classify::WrappingRecovered {
                delegation: Delegation::Wrapping,
                recovery: Recovery::Types(vec![parse_quote!(crate::Error), parse_quote!(Other)]),
                fallback: ClassificationSpec {
                    kind: Kind::PermissionDenied,
                    modifiers: vec![Modifier::InternalMessage],
                },
            }
        );
    }

    #[test]
    fn it_parses_relations_with_and_without_recovery() {
        assert_eq!(
            parse(parse_quote!(#[classify(not_found, caused_by)]))
                .expect("the attribute should parse"),
            Classify::Related {
                classification: ClassificationSpec {
                    kind: Kind::NotFound,
                    modifiers: vec![],
                },
                relation: Relation::CausedBy,
                recovery: None,
            }
        );
        assert_eq!(
            parse(parse_quote!(#[classify(internal, embedding, recover_with = recover_source)]))
                .expect("the attribute should parse"),
            Classify::Related {
                classification: ClassificationSpec {
                    kind: Kind::Internal,
                    modifiers: vec![],
                },
                relation: Relation::Embedding,
                recovery: Some(Recovery::Function(parse_quote!(recover_source))),
            }
        );
    }

    #[test]
    fn it_parses_the_escape_hatch() {
        assert_eq!(
            parse(parse_quote!(#[classify(with = pool_classification)]))
                .expect("the attribute should parse"),
            Classify::With {
                function: parse_quote!(pool_classification),
                arguments: None,
            }
        );
        let with_fields = parse(parse_quote!(#[classify(with = gdal_classification(kind))]))
            .expect("the attribute should parse");
        assert_eq!(
            with_fields,
            Classify::With {
                function: parse_quote!(gdal_classification),
                arguments: Some(vec![parse_quote!(kind)]),
            }
        );
        assert!(!with_fields.needs_source());
    }

    #[test]
    fn it_takes_the_strict_flag() {
        let mut attributes = Attributes::collect(&[parse_quote!(#[classify(strict)])])
            .expect("the attribute should parse")
            .expect("the attribute should be found");

        assert!(
            attributes
                .take_strict()
                .expect("`strict` should be accepted")
        );
        assert!(attributes.is_empty());
    }

    #[test]
    fn it_ignores_other_attributes() {
        let attributes = Attributes::collect(&[parse_quote!(#[snafu(display("x"))])])
            .expect("other attributes should be ignored");

        assert!(attributes.is_none());
    }

    #[test]
    fn it_rejects_malformed_attributes() {
        assert!(
            error(parse_quote!(#[classify(not_fund)]))
                .starts_with("unknown `classify` option `not_fund`")
        );
        assert_eq!(
            error(parse_quote!(#[classify(internal, not_found)])),
            "a level has one kind, but `internal` is already given"
        );
        assert!(error(parse_quote!(#[classify(transient)])).starts_with("missing kind"));
        assert!(
            error(parse_quote!(#[classify(internal, wrapping)]))
                .starts_with("`wrapping` takes the classification of its source")
        );
        assert_eq!(
            error(parse_quote!(#[classify(wrapping, recover(Error))])),
            "a recovered `wrapping` needs `fallback(...)` for a source that cannot be recovered"
        );
        assert_eq!(
            error(parse_quote!(#[classify(wrapping, label)])),
            "a level delegates to its source in one way, but `wrapping` is already given"
        );
        assert!(
            error(parse_quote!(#[classify(not_found, label)]))
                .starts_with("`label` takes the classification of its source")
        );
        assert_eq!(
            error(parse_quote!(#[classify(internal, recover(Error))])),
            "a recovered source needs `wrapping`, `label`, `caused_by` or `embedding`"
        );
        assert_eq!(
            error(parse_quote!(#[classify(internal, with = f)])),
            "`with = ...` decides the whole classification and takes no other options"
        );
        assert_eq!(
            error(parse_quote!(#[classify(internal, caused_by, embedding)])),
            "a level has one relation to its source, but `caused_by` is already given"
        );
        assert_eq!(
            error(parse_quote!(#[classify(internal, fallback(internal))])),
            "`fallback(...)` is only for `wrapping` or `label` with `recover(...)` or `recover_with`"
        );
        assert_eq!(
            error(parse_quote!(#[classify(wrapping, recover(E), fallback(wrapping))])),
            "`fallback(...)` takes a kind and modifiers only, e.g. `fallback(internal)`"
        );
        assert_eq!(
            error(parse_quote!(#[classify(strict)])),
            "`strict` belongs on the enum or struct, not on a variant"
        );
        assert_eq!(
            error(parse_quote!(#[classify(recover())])),
            "`recover(...)` needs at least one error type"
        );
    }
}
