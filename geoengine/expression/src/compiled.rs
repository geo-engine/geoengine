use crate::{
    ExpressionDependencies,
    error::{self, CompilationFailed, Compiler, ExpressionExecutionError},
};
use libloading::{Library, Symbol, library_filename};
use snafu::{ResultExt, ensure};
use std::{
    borrow::Cow,
    fs::File,
    io::Write,
    mem::ManuallyDrop,
    path::{Path, PathBuf},
    process::Command,
};
use tempfile::TempDir;

pub type Result<T, E = ExpressionExecutionError> = std::result::Result<T, E>;

/// Compiles and links an expression as a program and offers means to call it
pub struct LinkedExpression {
    library_folder: ManuallyDrop<TempDir>,
    library: ManuallyDrop<Library>,
    function_name: String,
    size_in_bytes: u64,
}

impl LinkedExpression {
    pub fn new(
        function_name: &str,
        code: &str,
        dependencies: &ExpressionDependencies,
    ) -> Result<Self> {
        let library_folder = tempfile::tempdir_in(dependencies.workspace_path())
            .context(error::CannotGenerateSourceCodeDirectory)?;

        // format code in debug mode
        let mut code = Cow::from(code);
        if std::cfg!(debug_assertions) {
            code = syn::parse_file(&code)
                .map_or_else(
                    |e| {
                        // fallback to unformatted code
                        tracing::error!("Cannot parse expression: {e}");
                        code.to_string()
                    },
                    |file| prettyplease::unparse(&file),
                )
                .into();
        }

        let input_filename = create_source_code_file(library_folder.path(), &code)
            .context(error::CannotGenerateSourceCodeFile)?;

        let library_filename = compile_file(library_folder.path(), &input_filename, dependencies)?;

        let size_in_bytes = std::fs::metadata(&library_filename)
            .context(error::LibraryMetadata)?
            .len();

        // SAFETY: the library was just compiled from the generated code of an expression, which has no initializers
        let library = unsafe { Library::new(library_filename) }.context(error::LinkExpression)?;

        Ok(Self {
            library_folder: ManuallyDrop::new(library_folder),
            library: ManuallyDrop::new(library),
            function_name: function_name.to_string(),
            size_in_bytes,
        })
    }

    /// The size of the shared library in the file system
    pub fn size_in_bytes(&self) -> u64 {
        self.size_in_bytes
    }

    /// Returns a function with 1 input parameters
    ///
    /// # Safety
    ///
    /// The caller must ensure that the function is called with the correct type of input parameter
    ///
    #[expect(
        clippy::type_complexity,
        reason = "the type is the signature of the function"
    )]
    pub unsafe fn function_1<A>(&self) -> Result<Symbol<'_, fn(A) -> Option<f64>>> {
        // SAFETY: the caller guarantees the type of the function, see `# Safety`
        unsafe {
            self.library
                .get(self.function_name.as_bytes())
                .context(error::LinkedFunctionNotFound {
                    name: self.function_name.clone(),
                })
        }
    }
    /// Returns a function with 3 input parameters
    ///
    /// # Safety
    ///
    /// The caller must ensure that the function is called with the correct type of input parameter
    ///
    #[expect(
        clippy::type_complexity,
        reason = "the type is the signature of the function"
    )]
    pub unsafe fn function_2<A, B>(&self) -> Result<Symbol<'_, fn(A, B) -> Option<f64>>> {
        // SAFETY: the caller guarantees the type of the function, see `# Safety`
        unsafe {
            self.library
                .get(self.function_name.as_bytes())
                .context(error::LinkedFunctionNotFound {
                    name: self.function_name.clone(),
                })
        }
    }

    /// Returns an n-ary function
    ///
    /// # Safety
    ///
    /// The caller must ensure that the function is called with the correct type of input and output parameters
    ///
    pub unsafe fn function_nary<F>(&self) -> Result<Symbol<'_, F>> {
        // SAFETY: the caller guarantees the type of the function, see `# Safety`
        unsafe {
            self.library
                .get(self.function_name.as_bytes())
                .context(error::LinkedFunctionNotFound {
                    name: self.function_name.clone(),
                })
        }
    }
}

impl Drop for LinkedExpression {
    fn drop(&mut self) {
        // first unlink program…
        // SAFETY: `library` is not used after this, because `self` is being dropped
        unsafe { ManuallyDrop::drop(&mut self.library) };

        // …then delete files
        // SAFETY: `library_folder` is not used after this, because `self` is being dropped
        unsafe { ManuallyDrop::drop(&mut self.library_folder) };
    }
}

fn create_source_code_file(
    library_folder: &Path,
    source_code: &str,
) -> Result<PathBuf, std::io::Error> {
    let input_filename = library_folder.join("expression.rs");

    let mut file = File::create(&input_filename)?;
    file.write_all(source_code.as_bytes())?;

    Ok(input_filename)
}

fn compile_file(
    library_folder: &Path,
    input_filename: &Path,
    dependencies: &ExpressionDependencies,
) -> Result<PathBuf> {
    let output_filename = library_folder.join(library_filename("expression"));

    let mut command = Command::new("rustc");
    command
        // the workspace's toolchain file selects the `rustc` that built the dependencies
        .current_dir(dependencies.workspace_path())
        .args(["--edition", "2024"])
        .args(["--crate-type", "cdylib"])
        .args(["-C", "opt-level=3"])
        .arg("-L")
        .arg(dependencies.linker_path());

    if !std::cfg!(debug_assertions) {
        command.args(["-A", "warnings"]);
    }

    let output = command
        .arg("-o")
        .arg(&output_filename)
        .arg(input_filename)
        .output()
        .context(Compiler)?;

    ensure!(
        output.status.success(),
        CompilationFailed {
            stderr: String::from_utf8_lossy(&output.stderr),
            stdout: String::from_utf8_lossy(&output.stdout),
        }
    );

    Ok(output_filename)
}

#[cfg(test)]
mod tests {
    use crate::{DataType, ExpressionParser, Parameter};

    use super::*;
    use geoengine_expression_deps::{MultiPoint, MultiPolygon};
    use quote::quote;

    #[test]
    #[allow(clippy::float_cmp)]
    fn it_compiles_hello_world() {
        let dependencies = ExpressionDependencies::new(
            ExpressionDependencies::test_workspaces_dir(),
            ExpressionDependencies::default_dependencies_dir(),
        )
        .unwrap();

        let source_code = quote! {
            extern crate geo;
            extern crate geoengine_expression_deps;

            use geo::{polygon};
            use geoengine_expression_deps::*;

            #[unsafe(no_mangle)]
            pub extern "Rust" fn area_of_polygon() -> Option<f64> {
                let polygon = MultiPolygon::from(polygon![
                    (x: 0., y: 0.),
                    (x: 5., y: 0.),
                    (x: 5., y: 6.),
                    (x: 0., y: 6.),
                    (x: 0., y: 0.),
                ]);

                polygon.area()
            }
        }
        .to_string();

        let linked_expression =
            LinkedExpression::new("area_of_polygon", &source_code, &dependencies).unwrap();

        assert_eq!(
            // SAFETY: the type matches the function in the source code
            unsafe {
                linked_expression
                    .function_nary::<fn() -> Option<f64>>()
                    .unwrap()
            }(),
            Some(30.0)
        );
    }

    #[test]
    fn it_compiles_an_expression() {
        use geo::{point, polygon};

        let dependencies = ExpressionDependencies::new(
            ExpressionDependencies::test_workspaces_dir(),
            ExpressionDependencies::default_dependencies_dir(),
        )
        .unwrap();

        let ast = ExpressionParser::new(
            &[
                Parameter::MultiPolygon("geom".into()),
                Parameter::Number("zero".into()),
            ],
            DataType::MultiPoint,
        )
        .unwrap()
        .parse(
            "expression",
            "
                if zero > 0 {
                    centroid(geom)
                } else {
                    centroid(geom)
                }",
        )
        .unwrap();

        let linked_expression =
            LinkedExpression::new(ast.name(), &ast.code(), &dependencies).unwrap();

        assert_eq!(
            // SAFETY: the type matches the parameters and the result type of the parser
            unsafe {
                linked_expression
                    .function_nary::<fn(MultiPolygon, f64) -> Option<MultiPoint>>()
                    .unwrap()
            }(
                MultiPolygon::from(polygon![
                    (x: 0., y: 0.),
                    (x: 5., y: 0.),
                    (x: 5., y: 6.),
                    (x: 0., y: 6.),
                    (x: 0., y: 0.),
                ]),
                0.
            ),
            Some(MultiPoint::from(point!(x: 2.5, y: 3.0)))
        );
    }

    #[test]
    fn it_compiles_rust_keywords_aliases_and_shadowed_parameters() {
        let dependencies = ExpressionDependencies::new(
            ExpressionDependencies::test_workspaces_dir(),
            ExpressionDependencies::default_dependencies_dir(),
        )
        .unwrap();

        let ast = ExpressionParser::new(
            &[
                Parameter::Number("type".into()),
                Parameter::Number("None".into()),
            ],
            DataType::Number,
        )
        .unwrap()
        .with_aliases([("A".into(), "type".into()), ("B".into(), "None".into())])
        .unwrap()
        .with_parameter_shadowing(true)
        .parse(
            "expression",
            // `A` still refers to the parameter `type` after it is shadowed
            "let type = A * 2; type + None + A",
        )
        .unwrap();

        assert_eq!(ast.used_aliases().collect::<Vec<_>>(), vec!["A"]);

        let linked_expression =
            LinkedExpression::new(ast.name(), &ast.code(), &dependencies).unwrap();

        assert_eq!(
            // SAFETY: the type matches the parameters and the result type of the parser
            unsafe {
                linked_expression
                    .function_nary::<fn(Option<f64>, Option<f64>) -> Option<f64>>()
                    .unwrap()
            }(Some(3.), Some(4.)),
            Some(13.)
        );
    }
}
