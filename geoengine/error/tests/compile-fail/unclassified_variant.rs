use geoengine_error::ClassifiedError;
use snafu::Snafu;

#[derive(Debug, Snafu, ClassifiedError)]
enum Error {
    #[snafu(display("Classified"))]
    #[classify(internal)]
    Classified,

    #[snafu(display("Forgotten"))]
    Forgotten,
}

fn main() {}
