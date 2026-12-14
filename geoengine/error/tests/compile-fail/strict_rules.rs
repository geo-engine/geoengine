use geoengine_error::ClassifiedError;
use snafu::Snafu;

#[derive(Debug, Snafu, ClassifiedError)]
#[classify(strict)]
enum Error {
    #[snafu(display("Could not read the file: {source}"))]
    #[classify(internal)]
    EmbeddedSource { source: std::io::Error },

    #[classify(internal)]
    NoDisplay,

    #[snafu(display("Could not parse the configuration: {cause}"))]
    #[classify(internal)]
    EmbeddedMarkedSource {
        #[snafu(source)]
        cause: std::num::ParseIntError,
    },

    #[snafu(context(false), display("IO error"))]
    #[classify(internal)]
    ContextFalse { source: std::fmt::Error },
}

fn main() {}
