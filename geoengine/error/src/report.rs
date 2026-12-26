use crate::kind::{ClassifiedError, Visibility};
use std::fmt;

/// A report of an error and the chain of its causes, for logs and other human readers.
///
/// It walks the chain via [`std::error::Error::source`] and keeps one message per level, the
/// top-level message first.
/// Its [`Display`](fmt::Display) renders one level per line, e.g.
///
/// ```text
/// The server could not start
///   1: Could not bind to address 127.0.0.1:3030
///   2: Address already in use (os error 98)
/// ```
///
/// Line breaks within a message are indented, so that they stay under their level.
/// [`ErrorReport::single_line`] renders all levels in one line, separated by `": "`.
///
/// # Transitional de-duplication
///
/// Many display texts still embed their cause (`"IOError: {source}"`), which would repeat
/// each cause in the report.
/// Until these texts describe only their own level, the report removes a cause's message
/// from the end of its parent's message if it follows a `":"` separator.
/// A parent whose message is identical to its cause's, e.g. an `#[error(transparent)]` variant,
/// is skipped.
/// This de-duplication will be removed once display texts no longer embed `{source}`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ErrorReport {
    messages: Vec<String>,
}

impl ErrorReport {
    /// Creates a report of `error` and all of its causes.
    pub fn new(error: &dyn std::error::Error) -> Self {
        let mut raw_messages = vec![error.to_string()];
        let mut source = error.source();
        while let Some(cause) = source {
            raw_messages.push(cause.to_string());
            source = cause.source();
        }

        let mut messages = Vec::with_capacity(raw_messages.len());
        let mut causes = raw_messages.iter().skip(1).map(Some).chain([None]);
        for message in &raw_messages {
            let message = match causes.next().flatten() {
                Some(cause) => without_embedded_cause(message, cause),
                None => message.as_str(),
            };
            let message = message.trim_end();
            if !message.is_empty() {
                messages.push(message.to_string());
            }
        }

        Self { messages }
    }

    /// Creates a report of the levels of `error` whose messages may be shown to API users.
    ///
    /// It walks the chain via [`ClassifiedError::classified_source`], starting at the top level,
    /// and stops at the first level with [`Visibility::Internal`] and at a source of a foreign
    /// crate, which is never public.
    /// It leaves out the messages of levels that are only a
    /// [label](crate::ErrorLevel::as_label) of the category of their source, e.g.
    /// `Expression error`, so that the first message says what happened.
    /// Embedded causes and transparent duplicates are removed as in [`ErrorReport::new`].
    /// The report has no messages if the top level is internal.
    pub fn public(error: &dyn ClassifiedError) -> Self {
        let mut messages = Vec::new();
        let mut level = Some(error);
        while let Some(current) = level {
            let classified = current.classify();
            if classified.classification().visibility() == Visibility::Internal {
                break;
            }
            let next = classified.source();
            if classified.is_label() {
                level = next;
                continue;
            }
            let cause = match next {
                Some(next) => Some(next.to_string()),
                None => current.source().map(ToString::to_string),
            };
            let message = current.to_string();
            let message = match &cause {
                Some(cause) => without_embedded_cause(&message, cause),
                None => message.as_str(),
            };
            let message = message.trim_end();
            if !message.is_empty() {
                messages.push(message.to_string());
            }
            level = next;
        }

        Self { messages }
    }

    /// The messages of the error and its causes, the top-level message first.
    pub fn messages(&self) -> &[String] {
        &self.messages
    }

    /// Renders the report in a single line, e.g. for compact contexts.
    pub fn single_line(&self) -> SingleLineErrorReport<'_> {
        SingleLineErrorReport { report: self }
    }
}

/// Removes `cause` from the end of `message` if it follows a `":"` separator, e.g. in
/// `"IOError: {source}"`.
/// Returns an empty string if both are identical.
fn without_embedded_cause<'m>(message: &'m str, cause: &str) -> &'m str {
    if cause.is_empty() {
        return message;
    }
    let Some(prefix) = message.strip_suffix(cause) else {
        return message;
    };
    let prefix = prefix.trim_end();
    if prefix.is_empty() {
        return prefix;
    }
    match prefix.strip_suffix(':') {
        Some(prefix) => prefix.trim_end(),
        None => message,
    }
}

impl fmt::Display for ErrorReport {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let mut messages = self.messages.iter();
        if let Some(message) = messages.next() {
            write_indented(f, message, "")?;
        }
        for (level, message) in messages.enumerate() {
            let label = format!("  {}: ", level + 1);
            write!(f, "\n{label}")?;
            write_indented(f, message, &" ".repeat(label.len()))?;
        }
        Ok(())
    }
}

/// Writes `message`, indenting all but its first line by `indentation`.
fn write_indented(f: &mut fmt::Formatter<'_>, message: &str, indentation: &str) -> fmt::Result {
    let mut lines = message.lines();
    if let Some(line) = lines.next() {
        write!(f, "{line}")?;
    }
    for line in lines {
        write!(f, "\n{indentation}{line}")?;
    }
    Ok(())
}

/// An [`ErrorReport`] rendered in a single line, the levels separated by `": "`.
/// Line breaks within a message become `"; "`.
#[derive(Debug, Clone, Copy)]
pub struct SingleLineErrorReport<'r> {
    report: &'r ErrorReport,
}

impl fmt::Display for SingleLineErrorReport<'_> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let lines = self.report.messages.iter().map(|message| {
            message
                .lines()
                .map(str::trim)
                .filter(|line| !line.is_empty())
        });
        for (level, message_lines) in lines.enumerate() {
            if level > 0 {
                write!(f, ": ")?;
            }
            for (index, line) in message_lines.enumerate() {
                if index > 0 {
                    write!(f, "; ")?;
                }
                write!(f, "{line}")?;
            }
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{Classification, ErrorLevel};
    use indoc::indoc;

    #[derive(Debug)]
    struct TestError {
        message: String,
        source: Option<Box<TestError>>,
    }

    impl TestError {
        fn chain(messages: &[&str]) -> Self {
            messages
                .iter()
                .rev()
                .fold(None, |source, message| {
                    Some(TestError {
                        message: (*message).to_string(),
                        source: source.map(Box::new),
                    })
                })
                .expect("the test chain should have at least one message")
        }
    }

    impl fmt::Display for TestError {
        fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
            write!(f, "{}", self.message)
        }
    }

    impl std::error::Error for TestError {
        fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
            self.source
                .as_deref()
                .map(|source| source as &(dyn std::error::Error + 'static))
        }
    }

    #[test]
    fn it_reports_a_plain_chain() {
        let error = TestError::chain(&[
            "The server could not start",
            "Could not bind to address 127.0.0.1:3030",
            "Address already in use (os error 98)",
        ]);

        let report = ErrorReport::new(&error);

        assert_eq!(
            report.messages(),
            [
                "The server could not start",
                "Could not bind to address 127.0.0.1:3030",
                "Address already in use (os error 98)",
            ]
        );
        assert_eq!(
            report.to_string(),
            indoc! {"
                The server could not start
                  1: Could not bind to address 127.0.0.1:3030
                  2: Address already in use (os error 98)"}
        );
        assert_eq!(
            report.single_line().to_string(),
            "The server could not start: Could not bind to address 127.0.0.1:3030: Address already in use (os error 98)"
        );
    }

    #[test]
    fn it_removes_embedded_sources() {
        let error = TestError::chain(&[
            "Could not load dataset: IOError: file not found",
            "IOError: file not found",
            "file not found",
        ]);

        let report = ErrorReport::new(&error);

        assert_eq!(
            report.messages(),
            ["Could not load dataset", "IOError", "file not found"]
        );
    }

    #[test]
    fn it_keeps_messages_that_end_with_their_cause_after_a_space() {
        let error = TestError::chain(&["Layer not found", "not found"]);

        let report = ErrorReport::new(&error);

        assert_eq!(report.messages(), ["Layer not found", "not found"]);
    }

    #[test]
    fn it_keeps_messages_that_end_with_a_short_cause() {
        let error = TestError::chain(&["Invalid id", "id"]);

        let report = ErrorReport::new(&error);

        assert_eq!(report.messages(), ["Invalid id", "id"]);
    }

    #[test]
    fn it_removes_embedded_sources_with_spaces_around_the_separator() {
        let error =
            TestError::chain(&["Could not load dataset :  file not found", "file not found"]);

        let report = ErrorReport::new(&error);

        assert_eq!(
            report.messages(),
            ["Could not load dataset", "file not found"]
        );
    }

    #[test]
    fn it_skips_transparent_duplicates() {
        let error = TestError::chain(&["file not found", "file not found", "os error 2"]);

        let report = ErrorReport::new(&error);

        assert_eq!(report.messages(), ["file not found", "os error 2"]);
        assert_eq!(
            report.to_string(),
            indoc! {"
                file not found
                  1: os error 2"}
        );
    }

    #[test]
    fn it_keeps_messages_that_do_not_end_with_their_cause() {
        let error = TestError::chain(&["Could not read file (file not found)", "file not found"]);

        let report = ErrorReport::new(&error);

        assert_eq!(
            report.messages(),
            ["Could not read file (file not found)", "file not found"]
        );
    }

    #[test]
    fn it_keeps_messages_that_end_with_their_cause_within_a_word() {
        let error = TestError::chain(&["Failed reconfiguration", "configuration"]);

        let report = ErrorReport::new(&error);

        assert_eq!(
            report.messages(),
            ["Failed reconfiguration", "configuration"]
        );
    }

    #[test]
    fn it_indents_line_breaks_under_their_level() {
        let error = TestError::chain(&[
            "Invalid request\nfor user 42",
            "ValidationError",
            "email: invalid\npassword: invalid length\n",
        ]);

        let report = ErrorReport::new(&error);

        assert_eq!(
            report.to_string(),
            indoc! {"
                Invalid request
                for user 42
                  1: ValidationError
                  2: email: invalid
                     password: invalid length"}
        );
    }

    #[test]
    fn it_renders_line_breaks_in_a_single_line() {
        let error = TestError::chain(&[
            "ValidationError",
            indoc! {"
                email: invalid
                password: invalid length
            "},
        ]);

        let report = ErrorReport::new(&error);

        assert_eq!(
            report.single_line().to_string(),
            "ValidationError: email: invalid; password: invalid length"
        );
    }

    #[test]
    fn it_reports_a_single_error_without_source() {
        let error = TestError::chain(&["Something failed"]);

        let report = ErrorReport::new(&error);

        assert_eq!(report.messages(), ["Something failed"]);
        assert_eq!(report.to_string(), "Something failed");
        assert_eq!(report.single_line().to_string(), "Something failed");
    }

    #[derive(Debug)]
    enum ClassifiedTestSource {
        None,
        Classified(Box<ClassifiedTestError>),
        Foreign(TestError),
    }

    #[derive(Debug)]
    struct ClassifiedTestError {
        message: &'static str,
        classification: Classification,
        source: ClassifiedTestSource,
        label: bool,
    }

    impl ClassifiedTestError {
        fn new(message: &'static str, classification: Classification) -> Self {
            Self {
                message,
                classification,
                source: ClassifiedTestSource::None,
                label: false,
            }
        }

        fn marked_as_label(self) -> Self {
            Self {
                label: true,
                ..self
            }
        }

        fn caused_by(self, source: ClassifiedTestError) -> Self {
            Self {
                source: ClassifiedTestSource::Classified(Box::new(source)),
                ..self
            }
        }

        fn caused_by_foreign(self, source: TestError) -> Self {
            Self {
                source: ClassifiedTestSource::Foreign(source),
                ..self
            }
        }
    }

    impl fmt::Display for ClassifiedTestError {
        fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
            write!(f, "{}", self.message)
        }
    }

    impl std::error::Error for ClassifiedTestError {
        fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
            match &self.source {
                ClassifiedTestSource::None => None,
                ClassifiedTestSource::Classified(source) => Some(source.as_ref()),
                ClassifiedTestSource::Foreign(source) => Some(source),
            }
        }
    }

    impl ClassifiedError for ClassifiedTestError {
        fn classify(&self) -> ErrorLevel<'_> {
            let level: ErrorLevel<'_> = match &self.source {
                ClassifiedTestSource::Classified(source) => {
                    self.classification.caused_by(source.as_ref())
                }
                ClassifiedTestSource::None | ClassifiedTestSource::Foreign(_) => {
                    self.classification.into()
                }
            };
            if self.label { level.as_label() } else { level }
        }

        fn error_name(&self) -> &'static str {
            "ClassifiedTestError"
        }
    }

    #[test]
    fn it_reports_public_levels_until_the_first_internal_one() {
        let error = ClassifiedTestError::new(
            "Could not initialize operator",
            Classification::invalid_input(),
        )
        .caused_by(
            ClassifiedTestError::new("Unknown band 'nir'", Classification::invalid_input())
                .caused_by(ClassifiedTestError::new(
                    "Database error: relation does not exist",
                    Classification::internal(),
                )),
        );

        let report = ErrorReport::public(&error);

        assert_eq!(
            report.messages(),
            ["Could not initialize operator", "Unknown band 'nir'"]
        );
    }

    #[test]
    fn it_never_reports_foreign_sources_as_public() {
        let error = ClassifiedTestError::new(
            "Could not load dataset: permission denied (os error 13)",
            Classification::not_found(),
        )
        .caused_by_foreign(TestError::chain(&["permission denied (os error 13)"]));

        let report = ErrorReport::public(&error);

        assert_eq!(report.messages(), ["Could not load dataset"]);
    }

    #[test]
    fn it_removes_embedded_sources_and_transparent_duplicates_from_public_levels() {
        let error = ClassifiedTestError::new("Unknown band 'nir'", Classification::invalid_input())
            .caused_by(
                ClassifiedTestError::new("Unknown band 'nir'", Classification::invalid_input())
                    .caused_by(ClassifiedTestError::new(
                        "IOError: file not found",
                        Classification::internal(),
                    )),
            );
        let embedding = ClassifiedTestError::new(
            "Operator error: Unknown band 'nir'",
            Classification::invalid_input(),
        )
        .caused_by(error);

        let report = ErrorReport::public(&embedding);

        assert_eq!(report.messages(), ["Operator error", "Unknown band 'nir'"]);
    }

    #[test]
    fn it_leaves_out_labels_of_the_category_of_their_source() {
        let error = ClassifiedTestError::new(
            "Authorization error: User does not exist or password is wrong.",
            Classification::unauthenticated(),
        )
        .marked_as_label()
        .caused_by(ClassifiedTestError::new(
            "User does not exist or password is wrong.",
            Classification::invalid_input(),
        ));

        assert_eq!(
            ErrorReport::public(&error).messages(),
            ["User does not exist or password is wrong."]
        );
        assert_eq!(
            ErrorReport::new(&error).messages(),
            [
                "Authorization error",
                "User does not exist or password is wrong."
            ],
            "the log keeps the label"
        );
    }

    #[test]
    fn it_reports_nothing_public_for_a_label_over_an_internal_level() {
        let error =
            ClassifiedTestError::new("Permission error", Classification::permission_denied())
                .marked_as_label()
                .caused_by(ClassifiedTestError::new(
                    "relation does not exist",
                    Classification::internal(),
                ));

        assert_eq!(ErrorReport::public(&error).messages(), Vec::<String>::new());
    }

    #[test]
    fn it_reports_nothing_public_for_an_internal_top_level() {
        let error =
            ClassifiedTestError::new("Pool timed out", Classification::internal()).caused_by(
                ClassifiedTestError::new("Unknown band 'nir'", Classification::invalid_input()),
            );

        let report = ErrorReport::public(&error);

        assert_eq!(report.messages(), Vec::<String>::new());
    }
}
