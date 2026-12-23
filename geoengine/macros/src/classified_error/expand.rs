//! Generation of the `impl ClassifiedError` from the parsed attributes.

use super::attribute::{Attributes, ClassificationSpec, Classify, Modifier, Recovery, Relation};
use super::rules::{SnafuAttributes, source_field};
use proc_macro2::TokenStream;
use quote::{format_ident, quote, quote_spanned};
use syn::{Data, DeriveInput, Fields, Ident, spanned::Spanned};

/// Expands `#[derive(ClassifiedError)]` on an enum or a struct.
pub fn derive(input: &DeriveInput) -> syn::Result<TokenStream> {
    let mut type_attributes = Attributes::collect(&input.attrs)?;
    let strict = match &mut type_attributes {
        Some(attributes) => attributes.take_strict()?,
        None => false,
    };

    let (body, name) = match &input.data {
        Data::Enum(data) => {
            if let Some(attributes) = type_attributes.filter(|attributes| !attributes.is_empty()) {
                return Err(syn::Error::new(
                    attributes.span(),
                    "on an enum, `#[classify(...)]` belongs on each variant; the enum only takes `#[classify(strict)]`",
                ));
            }
            let mut arms = Vec::with_capacity(data.variants.len());
            let mut name_arms = Vec::with_capacity(data.variants.len());
            let mut errors = Errors::default();
            for variant in &data.variants {
                match VariantArm::parse(&variant.ident, &variant.attrs, &variant.fields, strict) {
                    Ok(arm) => {
                        arms.push(arm.expand(true));
                        name_arms.push(arm.expand_name());
                    }
                    Err(error) => errors.push(error),
                }
            }
            errors.into_result()?;
            if arms.is_empty() {
                (quote!(match *self {}), quote!(match *self {}))
            } else {
                (
                    quote! {
                        match self {
                            #(#arms)*
                        }
                    },
                    quote! {
                        match self {
                            #(#name_arms)*
                        }
                    },
                )
            }
        }
        Data::Struct(data) => {
            let attributes = type_attributes.filter(|attributes| !attributes.is_empty());
            let Some(attributes) = attributes else {
                return Err(syn::Error::new(
                    input.ident.span(),
                    format!(
                        "`{}` has no `#[classify(...)]` attribute; classify it, e.g. with `#[classify(internal)]`",
                        input.ident
                    ),
                ));
            };
            let arm = VariantArm::from_attributes(
                &input.ident,
                &input.attrs,
                &data.fields,
                attributes,
                strict,
            )?;
            let name = input.ident.to_string();
            (arm.expand(false), quote!(#name))
        }
        Data::Union(data) => {
            return Err(syn::Error::new(
                data.union_token.span(),
                "`ClassifiedError` cannot be derived for unions",
            ));
        }
    };

    let ident = &input.ident;
    let (impl_generics, type_generics, where_clause) = input.generics.split_for_impl();
    // a type with generic parameters may not be `'static`, so it keeps the default `None`
    let as_any = input.generics.params.is_empty().then(|| {
        quote! {
            fn as_any(&self) -> ::core::option::Option<&dyn ::core::any::Any> {
                ::core::option::Option::Some(self)
            }
        }
    });
    Ok(quote! {
        #[automatically_derived]
        impl #impl_generics ::geoengine_error::ClassifiedError for #ident #type_generics #where_clause {
            #[allow(clippy::too_many_lines, clippy::match_same_arms)]
            fn classify(&self) -> ::geoengine_error::ErrorLevel<'_> {
                #body
            }

            fn error_name(&self) -> &'static str {
                #name
            }

            #as_any
        }
    })
}

/// Collects the errors of all variants, so that one compilation reports all of them.
#[derive(Default)]
struct Errors(Option<syn::Error>);

impl Errors {
    fn push(&mut self, error: syn::Error) {
        match &mut self.0 {
            Some(errors) => errors.combine(error),
            None => self.0 = Some(error),
        }
    }

    fn into_result(self) -> syn::Result<()> {
        match self.0 {
            Some(error) => Err(error),
            None => Ok(()),
        }
    }
}

/// One variant (or the struct) with its validated classification.
#[derive(Debug)]
struct VariantArm<'a> {
    ident: &'a Ident,
    fields: &'a Fields,
    source: Option<&'a Ident>,
    classify: Classify,
}

impl<'a> VariantArm<'a> {
    fn parse(
        ident: &'a Ident,
        attrs: &[syn::Attribute],
        fields: &'a Fields,
        strict: bool,
    ) -> syn::Result<Self> {
        let Some(attributes) = Attributes::collect(attrs)? else {
            return Err(syn::Error::new(
                ident.span(),
                format!(
                    "variant `{ident}` has no `#[classify(...)]` attribute; every variant is classified, e.g. with `#[classify(internal)]` or `#[classify(wrapping)]`"
                ),
            ));
        };
        Self::from_attributes(ident, attrs, fields, attributes, strict)
    }

    fn from_attributes(
        ident: &'a Ident,
        attrs: &[syn::Attribute],
        fields: &'a Fields,
        attributes: Attributes,
        strict: bool,
    ) -> syn::Result<Self> {
        if let Fields::Unnamed(unnamed) = fields {
            return Err(syn::Error::new(
                unnamed.span(),
                format!("`{ident}`: `ClassifiedError` supports named fields only, like `snafu`"),
            ));
        }
        let source = source_field(fields)?;
        if strict {
            SnafuAttributes::collect(attrs)?.check_rules(ident, source)?;
        }
        let span = attributes.span();
        let classify = attributes.into_classify()?;

        if classify.needs_source() && source.is_none() {
            return Err(syn::Error::new(
                span,
                format!(
                    "`{ident}` has no source field (named `source` or marked with `#[snafu(source)]`) for this classification"
                ),
            ));
        }
        if let Classify::With {
            arguments: Some(arguments),
            ..
        } = &classify
        {
            for argument in arguments {
                let known = fields
                    .iter()
                    .any(|field| field.ident.as_ref() == Some(argument));
                if !known {
                    return Err(syn::Error::new(
                        argument.span(),
                        format!("`{ident}` has no field `{argument}`"),
                    ));
                }
            }
        }

        Ok(Self {
            ident,
            fields,
            source,
            classify,
        })
    }

    /// The fields that the expression uses.
    fn bindings(&self) -> Vec<&Ident> {
        match &self.classify {
            Classify::With {
                arguments: Some(arguments),
                ..
            } => arguments.iter().collect(),
            _ if self.classify.needs_source() => self.source.into_iter().collect(),
            _ => Vec::new(),
        }
    }

    /// A `match` arm for a variant, or the body for a struct.
    fn expand(&self, is_variant: bool) -> TokenStream {
        let ident = self.ident;
        let bindings = self.bindings();
        let expression = self.expression();
        let uses_as_classified = matches!(
            self.classify,
            Classify::Wrapping(_) | Classify::Related { recovery: None, .. }
        );
        let import = uses_as_classified.then(|| {
            quote!(
                use ::geoengine_error::AsClassifiedError as _;
            )
        });
        let pattern = match (self.fields, bindings.is_empty()) {
            (Fields::Unit, _) => quote!(),
            (_, true) => quote!({ .. }),
            (_, false) => quote!({ #(#bindings,)* .. }),
        };

        if is_variant {
            if let Some(import) = import {
                quote!(Self::#ident #pattern => { #import #expression })
            } else {
                quote!(Self::#ident #pattern => #expression,)
            }
        } else if bindings.is_empty() {
            quote!(#import #expression)
        } else {
            quote! {
                #import
                let Self #pattern = self;
                #expression
            }
        }
    }

    /// A `match` arm that returns the name of a variant.
    fn expand_name(&self) -> TokenStream {
        let ident = self.ident;
        let name = ident.to_string();
        let pattern = match self.fields {
            Fields::Unit => quote!(),
            Fields::Named(_) | Fields::Unnamed(_) => quote!({ .. }),
        };
        quote!(Self::#ident #pattern => #name,)
    }

    fn expression(&self) -> TokenStream {
        let source = self
            .source
            .map_or_else(|| format_ident!("source"), Clone::clone);
        match &self.classify {
            Classify::Leaf(classification) => {
                let classification = classification_expression(classification, &source);
                quote!(::geoengine_error::ErrorLevel::from(#classification))
            }
            Classify::Wrapping(delegation) => {
                let constructor = format_ident!("{}", delegation.name());
                quote!(::geoengine_error::ErrorLevel::#constructor(#source.as_classified_error()))
            }
            Classify::WrappingRecovered {
                delegation,
                recovery,
                fallback,
            } => {
                let constructor = format_ident!("{}_recovered", delegation.name());
                let recovered = recovery_expression(recovery, &source);
                let fallback = classification_expression(fallback, &source);
                quote!(::geoengine_error::ErrorLevel::#constructor(#recovered, #fallback))
            }
            Classify::Related {
                classification,
                relation,
                recovery,
            } => {
                let classification = classification_expression(classification, &source);
                match recovery {
                    None => {
                        let method = relation_method(*relation, false);
                        quote!(#classification.#method(#source.as_classified_error()))
                    }
                    Some(recovery) => {
                        let method = relation_method(*relation, true);
                        let recovered = recovery_expression(recovery, &source);
                        quote!(#classification.#method(#recovered))
                    }
                }
            }
            Classify::With {
                function,
                arguments,
            } => match arguments {
                Some(arguments) => quote_spanned!(function.span()=> #function(#(#arguments),*)),
                None => quote_spanned!(function.span()=> #function(#source)),
            },
        }
    }
}

fn relation_method(relation: Relation, recovered: bool) -> Ident {
    let name = match (relation, recovered) {
        (Relation::CausedBy, false) => "caused_by",
        (Relation::CausedBy, true) => "caused_by_recovered",
        (Relation::Embedding, false) => "embedding",
        (Relation::Embedding, true) => "embedding_recovered",
    };
    format_ident!("{name}")
}

/// `Classification::kind()` followed by the modifiers in the order in which they are written.
fn classification_expression(classification: &ClassificationSpec, source: &Ident) -> TokenStream {
    let constructor = format_ident!("{}", classification.kind.name());
    let modifiers = classification
        .modifiers
        .iter()
        .map(|modifier| modifier_expression(modifier, source));
    quote!(::geoengine_error::Classification::#constructor() #(#modifiers)*)
}

fn modifier_expression(modifier: &Modifier, source: &Ident) -> TokenStream {
    match modifier {
        Modifier::Transient => quote!(.transient()),
        Modifier::InternalMessage => quote!(.internal_message()),
        Modifier::PublicMessage => quote!(.public_message()),
        Modifier::Transience(function) => quote!(.with_transience(#function(#source))),
    }
}

/// The recovered classified error behind a boxed source, an `Option<&dyn ClassifiedError>`.
fn recovery_expression(recovery: &Recovery, source: &Ident) -> TokenStream {
    match recovery {
        Recovery::Function(function) => quote!(#function(#source.as_ref())),
        Recovery::Types(types) => {
            let mut types = types.iter();
            let first = types.next().map(
                |first| quote!(::geoengine_error::recover_classified::<#first>(#source.as_ref())),
            );
            types.fold(first.unwrap_or_default(), |recovered, next| {
                quote! {
                    #recovered.or_else(|| ::geoengine_error::recover_classified::<#next>(#source.as_ref()))
                }
            })
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use pretty_assertions::assert_str_eq;
    use syn::parse_quote;

    fn expand(input: &DeriveInput) -> String {
        let tokens = derive(input).expect("the test input should expand");
        prettyplease::unparse(&syn::parse_quote!(#tokens))
    }

    fn expand_error(input: &DeriveInput) -> String {
        derive(input)
            .expect_err("the test input should be rejected")
            .to_string()
    }

    #[test]
    fn it_generates_one_arm_per_variant() {
        let input: DeriveInput = parse_quote! {
            enum Error {
                #[snafu(display("Dataset {name} does not exist"))]
                #[classify(not_found)]
                UnknownDataset { name: String },
                #[classify(external, transient, internal_message)]
                Unreachable,
                #[snafu(transparent)]
                #[classify(wrapping)]
                DataType { source: InnerError },
                #[classify(internal, caused_by)]
                Resolve { name: String, source: Box<dyn ClassifiedErrorSource> },
                #[classify(invalid_input, embedding)]
                Parse { source: ParseError },
                #[classify(wrapping, recover(crate::Error, Other), fallback(permission_denied, internal_message))]
                Boxed { source: Box<dyn ErrorSource> },
                #[classify(internal, caused_by, recover_with = recover_source)]
                Opaque { source: Box<dyn ErrorSource> },
                #[classify(external, transience = reqwest_transience, internal_message)]
                Reqwest { source: reqwest::Error },
                #[classify(with = bb8_classification)]
                Bb8 { source: bb8::RunError },
                #[classify(with = gdal_classification(kind))]
                Gdal { kind: GdalErrorKind, details: String },
            }
        };

        assert_str_eq!(
            expand(&input),
            prettyplease::unparse(&parse_quote! {
                #[automatically_derived]
                impl ::geoengine_error::ClassifiedError for Error {
                    #[allow(clippy::too_many_lines, clippy::match_same_arms)]
                    fn classify(&self) -> ::geoengine_error::ErrorLevel<'_> {
                        match self {
                            Self::UnknownDataset { .. } => {
                                ::geoengine_error::ErrorLevel::from(::geoengine_error::Classification::not_found())
                            }
                            Self::Unreachable => {
                                ::geoengine_error::ErrorLevel::from(
                                    ::geoengine_error::Classification::external()
                                        .transient()
                                        .internal_message(),
                                )
                            }
                            Self::DataType { source, .. } => {
                                use ::geoengine_error::AsClassifiedError as _;
                                ::geoengine_error::ErrorLevel::wrapping(source.as_classified_error())
                            }
                            Self::Resolve { source, .. } => {
                                use ::geoengine_error::AsClassifiedError as _;
                                ::geoengine_error::Classification::internal()
                                    .caused_by(source.as_classified_error())
                            }
                            Self::Parse { source, .. } => {
                                use ::geoengine_error::AsClassifiedError as _;
                                ::geoengine_error::Classification::invalid_input()
                                    .embedding(source.as_classified_error())
                            }
                            Self::Boxed { source, .. } => {
                                ::geoengine_error::ErrorLevel::wrapping_recovered(
                                    ::geoengine_error::recover_classified::<crate::Error>(source.as_ref())
                                        .or_else(|| ::geoengine_error::recover_classified::<Other>(source.as_ref())),
                                    ::geoengine_error::Classification::permission_denied().internal_message(),
                                )
                            }
                            Self::Opaque { source, .. } => {
                                ::geoengine_error::Classification::internal()
                                    .caused_by_recovered(recover_source(source.as_ref()))
                            }
                            Self::Reqwest { source, .. } => {
                                ::geoengine_error::ErrorLevel::from(
                                    ::geoengine_error::Classification::external()
                                        .with_transience(reqwest_transience(source))
                                        .internal_message(),
                                )
                            }
                            Self::Bb8 { source, .. } => bb8_classification(source),
                            Self::Gdal { kind, .. } => gdal_classification(kind),
                        }
                    }

                    fn error_name(&self) -> &'static str {
                        match self {
                            Self::UnknownDataset { .. } => "UnknownDataset",
                            Self::Unreachable => "Unreachable",
                            Self::DataType { .. } => "DataType",
                            Self::Resolve { .. } => "Resolve",
                            Self::Parse { .. } => "Parse",
                            Self::Boxed { .. } => "Boxed",
                            Self::Opaque { .. } => "Opaque",
                            Self::Reqwest { .. } => "Reqwest",
                            Self::Bb8 { .. } => "Bb8",
                            Self::Gdal { .. } => "Gdal",
                        }
                    }

                    fn as_any(&self) -> ::core::option::Option<&dyn ::core::any::Any> {
                        ::core::option::Option::Some(self)
                    }
                }
            })
        );
    }

    #[test]
    fn it_generates_the_body_of_a_struct() {
        let input: DeriveInput = parse_quote! {
            #[classify(invalid_input)]
            struct ParserError { source: PestError }
        };

        assert_str_eq!(
            expand(&input),
            prettyplease::unparse(&parse_quote! {
                #[automatically_derived]
                impl ::geoengine_error::ClassifiedError for ParserError {
                    #[allow(clippy::too_many_lines, clippy::match_same_arms)]
                    fn classify(&self) -> ::geoengine_error::ErrorLevel<'_> {
                        ::geoengine_error::ErrorLevel::from(::geoengine_error::Classification::invalid_input())
                    }

                    fn error_name(&self) -> &'static str {
                        "ParserError"
                    }

                    fn as_any(&self) -> ::core::option::Option<&dyn ::core::any::Any> {
                        ::core::option::Option::Some(self)
                    }
                }
            })
        );
    }

    #[test]
    fn it_names_every_unclassified_variant() {
        let input: DeriveInput = parse_quote! {
            enum Error {
                #[classify(internal)]
                Classified,
                First,
                Second { source: Error },
            }
        };

        let errors = derive(&input)
            .expect_err("unclassified variants should be rejected")
            .into_iter()
            .map(|error| error.to_string())
            .collect::<Vec<_>>();

        assert_eq!(
            errors,
            [
                "variant `First` has no `#[classify(...)]` attribute; every variant is classified, e.g. with `#[classify(internal)]` or `#[classify(wrapping)]`",
                "variant `Second` has no `#[classify(...)]` attribute; every variant is classified, e.g. with `#[classify(internal)]` or `#[classify(wrapping)]`",
            ]
        );
    }

    #[test]
    fn it_requires_a_source_field_where_the_classification_needs_one() {
        let input: DeriveInput = parse_quote! {
            enum Error {
                #[classify(wrapping)]
                NoSource { name: String },
            }
        };

        assert_eq!(
            expand_error(&input),
            "`NoSource` has no source field (named `source` or marked with `#[snafu(source)]`) for this classification"
        );
    }

    #[test]
    fn it_rejects_unknown_fields_of_the_escape_hatch() {
        let input: DeriveInput = parse_quote! {
            enum Error {
                #[classify(with = classification(knd))]
                Gdal { kind: Kind },
            }
        };

        assert_eq!(expand_error(&input), "`Gdal` has no field `knd`");
    }

    #[test]
    fn it_rejects_classifications_on_the_enum() {
        let input: DeriveInput = parse_quote! {
            #[classify(internal)]
            enum Error {
                #[classify(internal)]
                Variant,
            }
        };

        assert_eq!(
            expand_error(&input),
            "on an enum, `#[classify(...)]` belongs on each variant; the enum only takes `#[classify(strict)]`"
        );
    }

    #[test]
    fn it_rejects_tuple_variants() {
        let input: DeriveInput = parse_quote! {
            enum Error {
                #[classify(internal)]
                Tuple(String),
            }
        };

        assert_eq!(
            expand_error(&input),
            "`Tuple`: `ClassifiedError` supports named fields only, like `snafu`"
        );
    }

    #[test]
    fn it_checks_the_rules_only_if_strict() {
        let lenient: DeriveInput = parse_quote! {
            enum Error {
                #[snafu(display("Could not load: {source}"))]
                #[classify(internal)]
                Load { source: std::io::Error },
            }
        };
        let strict: DeriveInput = parse_quote! {
            #[classify(strict)]
            enum Error {
                #[snafu(display("Could not load: {source}"))]
                #[classify(internal)]
                Load { source: std::io::Error },
            }
        };

        assert!(derive(&lenient).is_ok());
        assert_eq!(
            expand_error(&strict),
            "the display text of `Load` must not embed its source; the report assembles the chain"
        );
    }

    #[test]
    fn it_generates_an_empty_match_for_an_enum_without_variants() {
        let input: DeriveInput = parse_quote!(
            enum Never {}
        );

        assert!(expand(&input).contains("match *self {}"));
    }
}
