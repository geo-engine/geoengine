use geoengine_error::classified_error;

#[classified_error(suffix = Snafu)]
enum UnknownArgument {
    #[error(internal, "Text")]
    Variant,
}

#[classified_error]
enum Misused {
    #[error]
    WithoutClassification,

    #[error("Text only")]
    TextOnly,

    #[error(internal, format!("{}", 1))]
    TextNotALiteral,

    Unclassified,

    #[snafu(display("Old style"))]
    #[error(internal)]
    OldStyle,
}

#[classified_error]
enum UnknownKind {
    #[error(not_fund, "Typo in the kind")]
    Typo,
}

#[classified_error(strict)]
enum Strict {
    #[error(internal, caused_by, "Embeds {source}")]
    Embeds { source: UnknownKind },
}

fn main() {}
