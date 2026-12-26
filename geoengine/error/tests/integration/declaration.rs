use geoengine_error::{ClassifiedError, ErrorKind, ErrorReport, classified_error};
use snafu::{IntoError, ResultExt};

#[classified_error]
#[derive(Clone, PartialEq)]
enum InnerError {
    /// Doc comments pass through.
    #[error(invalid_input, "Band {band} does not exist")]
    UnknownBand { band: u32 },

    #[error(internal, transient, "Pool timed out after {seconds} s", seconds = millis / 1000)]
    PoolTimeout { millis: u64 },
}

#[classified_error(strict)]
enum OuterError {
    #[error(transparent)]
    Inner { source: InnerError },

    #[error(not_found, caused_by, "Dataset '{name}' does not exist")]
    UnknownDataset { name: String, source: InnerError },

    #[error(wrapping, "Cannot read the band")]
    ReadBand {
        #[source(from(InnerError, Box::new))]
        source: Box<InnerError>,
    },

    #[error(external, internal_message, "Cannot open the file")]
    OpenFile {
        #[source]
        cause: std::io::Error,
    },

    #[error(invalid_input, "Unexpected source")]
    NotASource {
        #[source(false)]
        source: String,
    },
}

#[classified_error(visibility = pub, module = selectors)]
enum ModuleError {
    #[error(conflict, "Name '{name}' is taken")]
    NameTaken { name: String },

    #[error(wrapping, no_context, "Inner error")]
    Inner { source: InnerError },
}

#[classified_error(debug = false)]
#[error(internal, public_message, "Something internal happened")]
struct StructError;

impl std::fmt::Debug for StructError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("custom")
    }
}

#[test]
fn it_translates_texts_and_classifications() {
    let unknown_band = InnerError::UnknownBand { band: 3 };
    assert_eq!(unknown_band.to_string(), "Band 3 does not exist");
    assert_eq!(unknown_band.kind(), ErrorKind::InvalidInput);
    assert_eq!(unknown_band.clone(), unknown_band);

    let timeout = InnerError::PoolTimeout { millis: 5000 };
    assert_eq!(timeout.to_string(), "Pool timed out after 5 s");
    assert!(timeout.is_transient());

    assert_eq!(StructError.to_string(), "Something internal happened");
    assert_eq!(StructError.kind(), ErrorKind::Internal);
    assert_eq!(format!("{StructError:?}"), "custom");
}

#[classified_error]
#[error(not_found, "Nothing found")]
struct NothingFound;

#[test]
fn it_names_the_selector_of_a_struct_with_the_suffix_context() {
    // `snafu` drops the trailing `Error` of `StructError` before it appends the suffix
    assert_eq!(StructContext.build().kind(), ErrorKind::Internal);
    assert_eq!(NothingFoundContext.build().kind(), ErrorKind::NotFound);
}

#[test]
fn it_creates_selectors_without_suffix() {
    let unknown: Result<(), InnerError> = UnknownBand { band: 7_u32 }.fail();
    let error = unknown
        .context(UnknownDataset { name: "ndvi" })
        .expect_err("the selector should build an error");
    assert_eq!(error.kind(), ErrorKind::NotFound);
    assert_eq!(
        ErrorReport::new(&error).messages(),
        ["Dataset 'ndvi' does not exist", "Band 7 does not exist"]
    );

    let taken = selectors::NameTaken { name: "ndvi" }.build();
    assert_eq!(taken.kind(), ErrorKind::Conflict);
}

#[test]
fn it_translates_transparent_and_source_attributes() {
    let inner: OuterError = InnerError::PoolTimeout { millis: 1000 }.into();
    assert_eq!(inner.to_string(), "Pool timed out after 1 s");
    assert!(inner.classify().is_wrapping());
    assert!(inner.is_transient());

    let read_band = ReadBand.into_error(InnerError::UnknownBand { band: 1 });
    assert_eq!(read_band.kind(), ErrorKind::InvalidInput);

    let open_file = OpenFile.into_error(std::io::Error::other("disk full"));
    assert_eq!(open_file.kind(), ErrorKind::External);
    assert!(std::error::Error::source(&open_file).is_some());

    let not_a_source = NotASource { source: "text" }.build();
    assert!(std::error::Error::source(&not_a_source).is_none());

    let no_context: ModuleError = InnerError::UnknownBand { band: 2 }.into();
    assert_eq!(no_context.kind(), ErrorKind::InvalidInput);
}
