use geoengine_error::ClassifiedError;
use snafu::Snafu;

#[derive(Debug, Snafu, ClassifiedError)]
enum Error {
    #[snafu(display("Unknown kind"))]
    #[classify(not_fund)]
    UnknownKind,

    #[snafu(display("Two kinds"))]
    #[classify(internal, not_found)]
    TwoKinds,

    #[snafu(display("Wrapping without source"))]
    #[classify(wrapping)]
    WrappingWithoutSource { name: String },

    #[snafu(display("Recovered without fallback"))]
    #[classify(wrapping, recover(Error))]
    RecoveredWithoutFallback { source: Box<dyn std::error::Error + Send + Sync> },
}

fn main() {}
