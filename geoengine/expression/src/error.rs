use crate::codegen::DataType;
use geoengine_error::{Classification, ClassifiedError, ErrorLevel};
use snafu::Snafu;
use std::fmt::{Debug, Display};

/// An expression error type that concern the compilation, linkage and execution of an expression
#[derive(Debug, Snafu, ClassifiedError)]
#[classify(strict)]
#[snafu(visibility(pub(crate)))]
#[snafu(context(suffix(false)))] // disables default `Snafu` suffix
pub enum ExpressionExecutionError {
    /// The `path` is only in `Debug`, since `Display` is shown to users
    #[snafu(display("Cannot create the expression workspace"))]
    #[classify(internal)]
    WorkspaceDir {
        source: std::io::Error,
        path: std::path::PathBuf,
    },

    /// The `path` is only in `Debug`, since `Display` is shown to users
    #[snafu(display("Cannot set up the expression workspace"))]
    #[classify(internal)]
    Workspace {
        source: std::io::Error,
        path: std::path::PathBuf,
    },

    #[snafu(display(
        "Cannot find the expression dependencies in {}; set `[expression] dependencies_path` to the directory built with this binary",
        path.display()
    ))]
    #[classify(internal)]
    DepsMissing {
        source: std::io::Error,
        path: std::path::PathBuf,
    },

    #[snafu(display(
        "The expression dependencies in {} were built for another binary (fingerprint {actual} instead of {expected})",
        path.display()
    ))]
    #[classify(internal)]
    DepsMismatch {
        path: std::path::PathBuf,
        expected: String,
        actual: String,
    },

    #[snafu(display(
        "The expressions must be compiled with `{expected}`, with which their dependencies were built, but `rustc -V` returned `{actual}`"
    ))]
    #[classify(internal)]
    RustcMismatch { expected: String, actual: String },

    #[snafu(display("Cannot store source code in temporary file"))]
    #[classify(internal)]
    CannotGenerateSourceCodeFile { source: std::io::Error },

    #[snafu(display("Cannot format source code"))]
    #[classify(internal)]
    CannotFormatSourceCodeFile { source: std::io::Error },

    #[snafu(display("Cannot store source code in temporary directory"))]
    #[classify(internal)]
    CannotGenerateSourceCodeDirectory { source: std::io::Error },

    #[snafu(display("Cannot compile expression"))]
    #[classify(internal)]
    Compiler { source: std::io::Error },

    #[snafu(display("Cannot read the size of the compiled expression"))]
    #[classify(internal)]
    LibraryMetadata { source: std::io::Error },

    #[snafu(display("Cannot load expression for execution"))]
    #[classify(internal)]
    LinkExpression { source: libloading::Error },

    #[snafu(display("Error during compilation of expression."))]
    #[classify(internal)]
    CompilationFailed { stderr: String, stdout: String },

    #[snafu(display("Unknown function in expression: {name}"))]
    #[classify(internal)]
    LinkedFunctionNotFound {
        source: libloading::Error,
        name: String,
    },
}

/// The user's expression does not parse or is semantically wrong.
///
/// Its display text is a single sentence that says what is wrong.
/// Its source is the [`CodeFrame`] that shows where in the code, unless the error concerns the
/// definition of the expression as a whole, e.g. its name or its output type.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ExpressionParserError {
    reason: ParserErrorReason,
    frame: Option<CodeFrame>,
}

/// What is wrong with the expression.
#[derive(Debug, Clone, PartialEq, Eq)]
enum ParserErrorReason {
    /// The code does not match the grammar.
    Syntax(pest::error::ErrorVariant<crate::parser::Rule>),
    /// The code matches the grammar, but does not make sense.
    Semantic(ExpressionSemanticError),
}

impl Display for ParserErrorReason {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Syntax(variant) => f.write_str(&variant.message()),
            Self::Semantic(error) => Display::fmt(error, f),
        }
    }
}

impl Display for ExpressionParserError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        Display::fmt(&self.reason, f)
    }
}

impl std::error::Error for ExpressionParserError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        self.frame
            .as_ref()
            .map(|frame| frame as &(dyn std::error::Error + 'static))
    }
}

impl ClassifiedError for ExpressionParserError {
    fn classify(&self) -> ErrorLevel<'_> {
        let classification = Classification::invalid_input();
        match &self.frame {
            Some(frame) => classification.caused_by(frame),
            None => classification.into(),
        }
    }

    fn error_name(&self) -> &'static str {
        "ExpressionParserError"
    }
}

impl ExpressionParserError {
    pub(crate) fn from_syntactic_error(source: &crate::parser::PestError) -> Self {
        Self {
            reason: ParserErrorReason::Syntax(source.variant.clone()),
            frame: Some(CodeFrame::from_pest_error(source)),
        }
    }

    pub(crate) fn from_semantic_error(source: ExpressionSemanticError, span: pest::Span) -> Self {
        Self {
            reason: ParserErrorReason::Semantic(source),
            frame: Some(CodeFrame::from_span(span)),
        }
    }

    /// An error of the definition of the expression as a whole, which has no place in the code.
    pub(crate) fn from_definition_error(source: ExpressionSemanticError) -> Self {
        Self {
            reason: ParserErrorReason::Semantic(source),
            frame: None,
        }
    }
}

impl ExpressionSemanticError {
    pub fn into_parser_error(self, span: pest::Span) -> ExpressionParserError {
        ExpressionParserError::from_semantic_error(self, span)
    }

    pub fn into_definition_parser_error(self) -> ExpressionParserError {
        ExpressionParserError::from_definition_error(self)
    }
}

/// A line and a column in the code of an expression, both counted from 1.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct LineColumn {
    pub line: usize,
    pub column: usize,
}

impl From<(usize, usize)> for LineColumn {
    fn from((line, column): (usize, usize)) -> Self {
        Self { line, column }
    }
}

/// What a [`CodeFrame`] marks in the code.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CodeMarker {
    /// A single position, e.g. where the grammar expected something else.
    Position(LineColumn),
    /// A part of the code, e.g. a function call with wrong arguments.
    /// `end` is exclusive.
    Span { start: LineColumn, end: LineColumn },
}

impl CodeMarker {
    fn start(self) -> LineColumn {
        match self {
            Self::Position(position) => position,
            Self::Span { start, .. } => start,
        }
    }

    fn end(self) -> Option<LineColumn> {
        match self {
            Self::Position(_) => None,
            Self::Span { end, .. } => Some(end),
        }
    }
}

/// The place in the code of an expression that an [`ExpressionParserError`] refers to.
///
/// It displays as the location frame of a compiler error, in the layout of `pest`: the line and
/// column, the code line and a line that marks the position (`^---`) or the span (`^---^`).
/// A span over several lines shows its first and its last line, and `...` for the lines in
/// between.
///
/// ```text
///  --> 1:5
///   |
/// 1 | 1 + undefinedVar
///   |     ^----------^
/// ```
#[derive(Debug, Clone, PartialEq, Eq, ClassifiedError)]
#[classify(invalid_input)]
pub struct CodeFrame {
    marker: CodeMarker,
    /// The first line of the marker.
    line: String,
    /// The last line of a span that ends on a later line than it starts.
    last_line: Option<String>,
}

impl CodeFrame {
    fn from_pest_error(error: &crate::parser::PestError) -> Self {
        let marker = match error.line_col {
            pest::error::LineColLocation::Pos(position) => CodeMarker::Position(position.into()),
            pest::error::LineColLocation::Span(start, end) => CodeMarker::Span {
                start: start.into(),
                end: end.into(),
            },
        };
        Self {
            marker,
            line: error.line().to_string(),
            last_line: None,
        }
    }

    fn from_span(span: pest::Span) -> Self {
        // `pest` computes the line and the columns, e.g. for a span that ends after a line break
        let error = crate::parser::PestError::new_from_span(
            pest::error::ErrorVariant::CustomError {
                message: String::new(),
            },
            span,
        );
        let last_line = span
            .lines()
            .skip(1)
            .last()
            .map(|line| line.trim_end_matches(['\r', '\n']).to_string());
        Self {
            last_line,
            ..Self::from_pest_error(&error)
        }
    }

    /// The line below the code line that marks the position or the span.
    fn underline(&self) -> String {
        let mut start = self.marker.start().column;
        let end = self.marker.end().map(|end| {
            let mut end = end.column;
            // a span over several lines can end in a column left of its start
            if start > end {
                std::mem::swap(&mut start, &mut end);
                start = start.saturating_sub(1);
                end += 1;
            }
            end
        });

        // keep tabs, so that the marker is under the same column as in the code line
        let mut underline: String = self
            .line
            .chars()
            .take(start.saturating_sub(1))
            .map(|c| if c == '\t' { '\t' } else { ' ' })
            .collect();

        match end {
            Some(end) => {
                underline.push('^');
                let width = end.saturating_sub(start);
                if width > 1 {
                    underline.push_str(&"-".repeat(width - 2));
                    underline.push('^');
                }
            }
            None => underline.push_str("^---"),
        }

        underline
    }
}

impl Display for CodeFrame {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let start = self.marker.start();
        let last_line_number = self.marker.end().map_or(start.line, |end| end.line);
        let width = start.line.max(last_line_number).to_string().len();
        let gutter = " ".repeat(width);

        writeln!(f, "{gutter}--> {}:{}", start.line, start.column)?;
        writeln!(f, "{gutter} |")?;
        writeln!(f, "{:>width$} | {}", start.line, self.line)?;
        if let Some(last_line) = &self.last_line {
            if last_line_number - start.line > 1 {
                writeln!(f, "{gutter} | ...")?;
            }
            writeln!(f, "{last_line_number:>width$} | {last_line}")?;
        }
        write!(f, "{gutter} | {}", self.underline())
    }
}

impl std::error::Error for CodeFrame {}

/// An expression error type that concern the parsing of user code
#[derive(Debug, Snafu, Clone, PartialEq, Eq, ClassifiedError)]
#[snafu(visibility(pub(crate)))]
#[snafu(context(suffix(false)))] // disables default `Snafu` suffix
pub enum ExpressionSemanticError {
    #[snafu(display("The expression function must have a name"))]
    #[classify(invalid_input)]
    EmptyExpressionName,

    #[snafu(display("A parameter name must not be empty"))]
    #[classify(invalid_input)]
    EmptyParameterName,

    #[snafu(display("The parameter `{parameter}` was defined multiple times"))]
    #[classify(invalid_input)]
    DuplicateParameterName { parameter: String },

    #[snafu(display("The alias `{alias}` refers to the unknown parameter `{target}`"))]
    #[classify(invalid_input)]
    AliasForUnknownParameter { alias: String, target: String },

    #[snafu(display("The alias `{alias}` has the same name as a parameter"))]
    #[classify(invalid_input)]
    AliasCollidesWithParameter { alias: String },

    #[snafu(display(
        "The variable `{variable}` was not defined. Available variables: {available}"
    ))]
    #[classify(invalid_input)]
    UnknownVariable { variable: String, available: String },

    #[snafu(display("The variable `{variable}` was already defined"))]
    #[classify(invalid_input)]
    VariableShadowing { variable: String },

    #[classify(invalid_input)]
    UnknownBooleanVariable { variable: String },

    #[snafu(display("Unknown function `{function}`"))]
    #[classify(invalid_input)]
    UnknownFunction { function: String },

    #[snafu(display(
        "Invalid function arguments for function `{name}`: expected {expected}, got {actual}",
        expected = display_strings(expected),
        actual = display_strings(actual)
    ))]
    #[classify(invalid_input)]
    InvalidFunctionArguments {
        name: String,
        expected: Vec<String>,
        actual: Vec<DataType>,
    },

    #[snafu(display("The if-then-else expression is missing a branch"))]
    #[classify(invalid_input)]
    MissingBranch,

    #[snafu(display("The if-then-else expression must have an else part"))]
    #[classify(invalid_input)]
    BranchStructureMalformed,

    #[snafu(display(
        "To output a value, the last statement must be an expression and not an assignment"
    ))]
    #[classify(invalid_input)]
    DoesNotEndWithExpression,

    #[snafu(display("Unexpected rule: {rule}"))]
    #[classify(internal)]
    UnexpectedRule { rule: String },

    #[snafu(display("Unexpected operator: expected (+, -, *, /, **), found {found}"))]
    #[classify(invalid_input)]
    UnexpectedOperator { found: String },

    #[snafu(display("Unexpected operator: expected (<, <=, ==, !=, >=, >), found {comparator}"))]
    #[classify(invalid_input)]
    UnexpectedComparator { comparator: String },

    #[snafu(display("Unexpected boolean rule: {rule}"))]
    #[classify(internal)]
    UnexpectedBooleanRule { rule: String },

    #[snafu(display("Unexpected boolean operator: {operator}"))]
    #[classify(invalid_input)]
    UnexpectedBooleanOperator { operator: String },

    #[snafu(display("A comparison needs a left part, a comparator and a right part"))]
    #[classify(invalid_input)]
    ComparisonNeedsThreeParts,

    #[snafu(display("An assignment needs a variable name and an expression"))]
    #[classify(invalid_input)]
    AssignmentNeedsTwoParts,

    #[snafu(display("The constant `{constant}` is not a number"))]
    #[classify(invalid_input)]
    ConstantIsNotAdNumber {
        source: std::num::ParseFloatError,
        constant: String,
    },

    #[snafu(display("The function call is missing a function name"))]
    #[classify(invalid_input)]
    MalformedFunctionCall,

    #[snafu(display("The expression of form `A IS NODATA` is missing the left part"))]
    #[classify(invalid_input)]
    MalformedIdentifierIsNodata,

    #[snafu(display("All branches of an if-then-else expression must output the same type"))]
    #[classify(invalid_input)]
    AllBranchesMustOutputSameType,

    #[snafu(display("Comparisons can only be used with numbers"))]
    #[classify(invalid_input)]
    ComparisonsMustBeUsedWithNumbers,

    #[snafu(display("Operators can only be used with numbers"))]
    #[classify(invalid_input)]
    OperatorsMustBeUsedWithNumbers,

    #[snafu(display(
        "The expression was expected to output `{expected}`, but it outputs `{actual}`"
    ))]
    #[classify(invalid_input)]
    WrongOutputType {
        expected: DataType,
        actual: DataType,
    },
}

/// User-facing display of a list of strings
fn display_strings<S: Display>(strings: &[S]) -> String {
    let mut output = String::new();
    output.push('[');
    for (i, string) in strings.iter().enumerate() {
        if i > 0 {
            output.push_str(", ");
        }
        output.push_str(&string.to_string());
    }
    output.push(']');
    output
}

/// This module only ensures that the error types are `Send` and `Sync`.
mod send_sync_ensurance {
    use super::*;

    #[allow(dead_code)]
    trait SendSyncEnsurance: Send + Sync {}

    impl SendSyncEnsurance for ExpressionExecutionError {}

    impl SendSyncEnsurance for ExpressionSemanticError {}

    impl SendSyncEnsurance for ExpressionParserError {}
}

#[cfg(test)]
mod classification_tests {
    use super::*;
    use crate::Parameter;
    use geoengine_error::{ErrorKind, ErrorReport, Visibility};
    use indoc::indoc;

    trait ClassifyingLevelName {
        fn classifying_level_name(&self) -> &'static str;
    }

    impl ClassifyingLevelName for ExpressionParserError {
        fn classifying_level_name(&self) -> &'static str {
            let error: &dyn ClassifiedError = self;
            error.classifying_level().error_name()
        }
    }

    #[test]
    fn it_classifies_parser_errors_as_public_invalid_input() {
        let error = ExpressionSemanticError::UnknownFunction {
            function: "foo".to_string(),
        }
        .into_definition_parser_error();

        assert_eq!(error.kind(), ErrorKind::InvalidInput);
        assert_eq!(error.visibility(), Visibility::Public);
        assert_eq!(ErrorReport::public(&error).messages(), [error.to_string()]);
    }

    fn parse(code: &str) -> ExpressionParserError {
        crate::ExpressionParser::new(&[Parameter::Number("ndvi".into())], DataType::Number)
            .expect("the parameters should be valid")
            .parse("expression", code)
            .expect_err("the code should not parse")
    }

    #[test]
    fn it_separates_the_sentence_from_the_code_frame() {
        let error = parse("1 + undefinedVar");

        assert_eq!(error.kind(), ErrorKind::InvalidInput);
        assert_eq!(error.classifying_level_name(), "ExpressionParserError");
        assert_eq!(
            ErrorReport::public(&error).messages(),
            [
                "The variable `undefinedVar` was not defined. Available variables: `ndvi`",
                indoc! {"
                     --> 1:5
                      |
                    1 | 1 + undefinedVar
                      |     ^----------^"}
            ]
        );
    }

    #[test]
    fn it_frames_the_position_of_a_syntax_error() {
        let error = parse("1 +* ndvi");

        assert_eq!(error.kind(), ErrorKind::InvalidInput);
        assert!(!error.to_string().contains('\n'));
        assert_eq!(
            std::error::Error::source(&error).map(ToString::to_string),
            Some(
                indoc! {"
                     --> 1:4
                      |
                    1 | 1 +* ndvi
                      |    ^---"}
                .to_string()
            )
        );
    }

    #[test]
    fn it_frames_spans_over_several_lines() {
        let code = "if true {\n  1\n} else {\n  ndvi\n} + undefined";
        let error = parse(code);

        assert_eq!(
            ErrorReport::new(&error).messages(),
            [
                "The variable `undefined` was not defined. Available variables: `ndvi`",
                indoc! {"
                     --> 5:5
                      |
                    5 | } + undefined
                      |     ^-------^"}
            ]
        );

        let input = "let a = 1;\nlet b = 2;\n\tlet c = 3;\na";
        let start = pest::Position::new(input, 4).expect("the position should be in the input");
        let end = pest::Position::new(input, 35).expect("the position should be in the input");
        let frame = CodeFrame::from_span(start.span(&end));
        assert_eq!(
            frame.to_string(),
            indoc! {"
                 --> 1:5
                  |
                1 | let a = 1;
                  | ...
                4 | a
                  | ^---^"}
        );
    }

    #[test]
    fn it_has_no_frame_for_errors_of_the_definition() {
        let error = ExpressionSemanticError::EmptyExpressionName.into_definition_parser_error();

        assert!(std::error::Error::source(&error).is_none());
        assert_eq!(
            ErrorReport::public(&error).messages(),
            ["The expression function must have a name"]
        );
    }

    #[test]
    fn it_classifies_semantic_errors_as_invalid_input() {
        let error = ExpressionSemanticError::WrongOutputType {
            expected: DataType::Number,
            actual: DataType::MultiPoint,
        };

        assert_eq!(error.kind(), ErrorKind::InvalidInput);
        assert!(!error.is_transient());
    }

    #[test]
    fn it_classifies_compilation_infrastructure_errors_as_internal() {
        let error = ExpressionExecutionError::Compiler {
            source: std::io::Error::other("rustc not found"),
        };

        assert_eq!(error.kind(), ErrorKind::Internal);
        assert_eq!(error.visibility(), Visibility::Internal);
    }
}
