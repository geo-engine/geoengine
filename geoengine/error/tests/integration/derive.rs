use geoengine_error::{
    ClassifiedBox, ClassifiedError, ClassifiedErrorSource, ErrorKind, ErrorLevel, ErrorReport,
    ErrorSource, Transience, Visibility,
};
use snafu::Snafu;

#[derive(Debug, Snafu, ClassifiedError)]
enum InnerError {
    #[snafu(display("Band {band} does not exist"))]
    #[classify(invalid_input)]
    UnknownBand { band: u32 },

    #[snafu(display("Database pool timed out"))]
    #[classify(internal, transient)]
    PoolTimeout,

    #[snafu(display("Query canceled"))]
    #[classify(cancelled)]
    Canceled,
}

#[derive(Debug, Snafu, ClassifiedError)]
#[snafu(display("Something internal happened"))]
#[classify(internal, public_message)]
struct PublicInternalError;

fn transience_of(source: &std::io::Error) -> Transience {
    if source.kind() == std::io::ErrorKind::TimedOut {
        Transience::Transient
    } else {
        Transience::Permanent
    }
}

#[allow(
    clippy::trivially_copy_pass_by_ref,
    reason = "`#[classify(with = ...)]` passes the fields of a variant by reference"
)]
fn level_of_kind(kind: &ErrorKind) -> ErrorLevel<'static> {
    geoengine_error::Classification::new(*kind).into()
}

fn recover_inner<'e>(
    source: &'e (dyn std::error::Error + 'static),
) -> Option<&'e dyn ClassifiedError> {
    geoengine_error::recover_classified::<InnerError>(source)
}

#[derive(Debug, Snafu, ClassifiedError)]
enum OuterError {
    #[snafu(transparent)]
    #[classify(wrapping)]
    Inner { source: InnerError },

    #[snafu(display("Boxed"))]
    #[classify(wrapping)]
    BoxedInner { source: Box<InnerError> },

    #[snafu(display("Higher crate"))]
    #[classify(wrapping)]
    Higher {
        source: Box<dyn ClassifiedErrorSource>,
    },

    #[snafu(display("Could not resolve {name}"))]
    #[classify(not_found, caused_by)]
    Resolve { name: String, source: InnerError },

    #[snafu(display("Operator error: {source}"))]
    #[classify(invalid_input, embedding)]
    Embedding { source: InnerError },

    #[snafu(display("Statistics error"))]
    #[classify(label)]
    Statistics { source: InnerError },

    #[snafu(display("Machine learning error"))]
    #[classify(label, recover(InnerError), fallback(internal))]
    MachineLearning { source: Box<dyn ErrorSource> },

    #[snafu(display("Meta data"))]
    #[classify(
        wrapping,
        recover(PublicInternalError, InnerError),
        fallback(external, internal_message)
    )]
    MetaData { source: Box<dyn ErrorSource> },

    #[snafu(display("Loading info"))]
    #[classify(internal, caused_by, recover_with = recover_inner)]
    LoadingInfo { source: Box<dyn ErrorSource> },

    #[snafu(display("Time parse: {source}"))]
    #[classify(internal, embedding, recover(InnerError))]
    TimeParse { source: Box<dyn ErrorSource> },

    #[snafu(display("IO"))]
    #[classify(external, transience = transience_of, internal_message)]
    Io { source: std::io::Error },

    #[snafu(display("Kind {kind:?}"))]
    #[classify(with = level_of_kind(kind))]
    Kind { kind: ErrorKind, details: String },
}

#[test]
fn it_derives_leaf_levels() {
    let unknown_band = InnerError::UnknownBand { band: 3 };
    assert_eq!(unknown_band.kind(), ErrorKind::InvalidInput);
    assert_eq!(unknown_band.visibility(), Visibility::Public);
    assert!(unknown_band.classified_source().is_none());

    assert!(InnerError::PoolTimeout.is_transient());
    assert_eq!(InnerError::Canceled.kind(), ErrorKind::Cancelled);

    assert_eq!(PublicInternalError.kind(), ErrorKind::Internal);
    assert_eq!(PublicInternalError.visibility(), Visibility::Public);
}

#[test]
fn it_derives_wrapping_levels_also_behind_boxes() {
    let inner = OuterError::Inner {
        source: InnerError::PoolTimeout,
    };
    let boxed = OuterError::BoxedInner {
        source: Box::new(InnerError::UnknownBand { band: 3 }),
    };
    let higher = OuterError::Higher {
        source: Box::new(InnerError::Canceled),
    };

    assert!(inner.is_transient());
    assert_eq!(boxed.kind(), ErrorKind::InvalidInput);
    assert_eq!(higher.kind(), ErrorKind::Cancelled);
    assert_eq!(
        higher.classified_source().map(ToString::to_string),
        Some("Query canceled".to_string())
    );
}

#[test]
fn it_derives_label_levels() {
    let statistics = OuterError::Statistics {
        source: InnerError::UnknownBand { band: 3 },
    };
    let recovered = OuterError::MachineLearning {
        source: Box::new(InnerError::UnknownBand { band: 3 }),
    };
    let foreign = OuterError::MachineLearning {
        source: Box::new(std::io::Error::other("disk full")),
    };

    assert_eq!(statistics.kind(), ErrorKind::InvalidInput);
    assert!(statistics.classify().is_wrapping());
    assert!(statistics.classify().is_label());
    assert_eq!(
        (&statistics as &dyn ClassifiedError)
            .classifying_level()
            .error_name(),
        "UnknownBand"
    );
    assert_eq!(
        ErrorReport::public(&statistics).messages(),
        ["Band 3 does not exist"]
    );
    assert_eq!(
        ErrorReport::public(&recovered).messages(),
        ["Band 3 does not exist"]
    );
    assert_eq!(foreign.kind(), ErrorKind::Internal);
    assert!(foreign.classify().is_label());
    assert_eq!(
        ErrorReport::public(&foreign).messages(),
        Vec::<String>::new()
    );
}

#[test]
fn it_names_variants_and_structs() {
    assert_eq!(InnerError::PoolTimeout.error_name(), "PoolTimeout");
    assert_eq!(
        InnerError::UnknownBand { band: 3 }.error_name(),
        "UnknownBand"
    );
    assert_eq!(PublicInternalError.error_name(), "PublicInternalError");
}

#[test]
fn it_finds_the_level_that_decides_the_classification() {
    let wrapped = OuterError::Higher {
        source: Box::new(OuterError::Inner {
            source: InnerError::UnknownBand { band: 3 },
        }),
    };
    let wrapped: &dyn ClassifiedError = &wrapped;
    assert_eq!(wrapped.classifying_level().error_name(), "UnknownBand");

    let own_kind = OuterError::Resolve {
        name: "ndvi".to_string(),
        source: InnerError::PoolTimeout,
    };
    let own_kind: &dyn ClassifiedError = &own_kind;
    assert_eq!(own_kind.classifying_level().error_name(), "Resolve");

    let unrecovered = OuterError::MetaData {
        source: Box::new(std::io::Error::other("disk full")),
    };
    let unrecovered: &dyn ClassifiedError = &unrecovered;
    assert_eq!(unrecovered.classifying_level().error_name(), "MetaData");

    let boxed = ClassifiedBox::boxed(InnerError::Canceled);
    let boxed: &dyn ClassifiedError = boxed.as_ref();
    assert_eq!(boxed.error_name(), "Canceled");
    assert_eq!(boxed.classifying_level().error_name(), "Canceled");
}

#[test]
fn it_derives_levels_with_a_meaning_of_their_own() {
    let resolve = OuterError::Resolve {
        name: "ndvi".to_string(),
        source: InnerError::PoolTimeout,
    };
    let embedding = OuterError::Embedding {
        source: InnerError::UnknownBand { band: 3 },
    };

    assert_eq!(resolve.kind(), ErrorKind::NotFound);
    assert!(resolve.is_transient());
    assert_eq!(embedding.kind(), ErrorKind::InvalidInput);
    assert_eq!(
        ErrorReport::public(&embedding).messages(),
        ["Operator error", "Band 3 does not exist"]
    );
}

#[test]
fn it_recovers_boxed_sources_or_falls_back() {
    let recovered = OuterError::MetaData {
        source: Box::new(InnerError::UnknownBand { band: 3 }),
    };
    let recovered_second = OuterError::MetaData {
        source: Box::new(PublicInternalError),
    };
    let foreign = OuterError::MetaData {
        source: Box::new(std::io::Error::other("disk full")),
    };

    assert_eq!(recovered.kind(), ErrorKind::InvalidInput);
    assert_eq!(recovered_second.kind(), ErrorKind::Internal);
    assert_eq!(foreign.kind(), ErrorKind::External);
    assert_eq!(foreign.visibility(), Visibility::Internal);
    assert!(foreign.classified_source().is_none());

    let caused = OuterError::LoadingInfo {
        source: Box::new(InnerError::PoolTimeout),
    };
    assert_eq!(caused.kind(), ErrorKind::Internal);
    assert!(caused.is_transient());

    let embedding_foreign = OuterError::TimeParse {
        source: Box::new(std::io::Error::other("invalid")),
    };
    assert_eq!(embedding_foreign.visibility(), Visibility::Internal);
}

#[test]
fn it_recovers_the_declared_types_in_classified_boxes() {
    let declared = OuterError::MetaData {
        source: ClassifiedBox::boxed(InnerError::Canceled),
    };
    let undeclared = OuterError::MetaData {
        source: ClassifiedBox::boxed(OuterError::Kind {
            kind: ErrorKind::Conflict,
            details: "duplicate".to_string(),
        }),
    };

    assert_eq!(declared.kind(), ErrorKind::Cancelled);
    assert_eq!(
        declared
            .classified_source()
            .map(ClassifiedError::error_name),
        Some("Canceled")
    );
    assert_eq!(undeclared.kind(), ErrorKind::External);
    assert!(undeclared.classified_source().is_none());
}

#[test]
fn it_applies_transience_functions_and_the_escape_hatch() {
    let timed_out = OuterError::Io {
        source: std::io::Error::from(std::io::ErrorKind::TimedOut),
    };
    let refused = OuterError::Io {
        source: std::io::Error::from(std::io::ErrorKind::PermissionDenied),
    };
    let kind = OuterError::Kind {
        kind: ErrorKind::Conflict,
        details: "duplicate".to_string(),
    };

    assert!(timed_out.is_transient());
    assert_eq!(timed_out.visibility(), Visibility::Internal);
    assert!(!refused.is_transient());
    assert_eq!(kind.kind(), ErrorKind::Conflict);
}

#[test]
fn it_finds_the_levels_of_a_type_behind_transparent_and_boxed_levels() {
    let transparent = OuterError::Inner {
        source: InnerError::UnknownBand { band: 3 },
    };
    let boxed = OuterError::BoxedInner {
        source: Box::new(InnerError::PoolTimeout),
    };

    let error: &dyn ClassifiedError = &transparent;
    assert!(matches!(
        error.levels_of_type::<InnerError>().collect::<Vec<_>>()[..],
        [InnerError::UnknownBand { band: 3 }]
    ));
    assert_eq!(error.levels_of_type::<OuterError>().count(), 1);
    assert_eq!(error.levels().count(), 2);

    let error: &dyn ClassifiedError = &boxed;
    assert!(matches!(
        error.levels_of_type::<InnerError>().collect::<Vec<_>>()[..],
        [InnerError::PoolTimeout]
    ));
}
