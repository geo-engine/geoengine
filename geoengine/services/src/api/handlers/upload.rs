use crate::api::model::responses::IdResponse;
use crate::contexts::{ApplicationContext, SessionContext};
use crate::datasets::upload::{FileId, FileUpload, Upload, UploadDb, UploadId, UploadRootPath};
use crate::error::Result;
use crate::error::{self, Error};
use crate::util::extractors::Path;
use crate::util::path_with_base_path;
use crate::util::route_filter::RouteFilter;
use crate::util::server::AppState;
use crate::util::server::routes;
use axum::extract::multipart::{Field, MultipartError, MultipartRejection};
use axum::extract::{DefaultBodyLimit, FromRequestParts, Multipart, State};
use axum::response::IntoResponse;
use gdal::vector::LayerAccess;
use geoengine_datatypes::util::Identifier;
use geoengine_error::classified_error;
use geoengine_operators::util::gdal::gdal_open_dataset;
use serde::{Deserialize, Serialize};
use snafu::ResultExt;
use std::path::PathBuf;
use tokio::{fs, io::AsyncWriteExt};
use utoipa::{PartialSchema, ToResponse, ToSchema};
use utoipa_axum::router::OpenApiRouter;

/// Errors while files are uploaded or the files of an upload are listed.
#[classified_error(module = upload_error, strict)]
pub enum UploadError {
    #[error(internal, "Cannot create the upload directory '{}'", path.display())]
    CreateUploadDirectory {
        path: PathBuf,
        source: std::io::Error,
    },

    /// The multipart body of the request is malformed or incomplete.
    #[error(
        invalid_input,
        caused_by,
        "Cannot read the uploaded files from the multipart body"
    )]
    ReadMultipartBody { source: MultipartBodyError },

    #[error(internal, "Cannot write the uploaded file '{}'", path.display())]
    WriteUploadedFile {
        path: PathBuf,
        source: std::io::Error,
    },

    #[error(internal, "Cannot list the files of the upload {upload_id}")]
    ListUploadFiles {
        upload_id: UploadId,
        source: std::io::Error,
    },

    #[error(internal, "Cannot access the directory of the upload {upload_id}")]
    AccessUploadDirectory {
        upload_id: UploadId,
        source: std::io::Error,
    },
}

/// What is wrong with the multipart body of an upload.
///
/// It keeps the message of the [`MultipartError`] or [`MultipartRejection`], which describes the
/// body that the client sent.
/// The message is public, since it tells the user what is wrong with the upload.
#[classified_error]
#[error(invalid_input, public_message, "{message}")]
pub struct MultipartBodyError {
    message: String,
}

impl UploadError {
    /// The error for a malformed or incomplete multipart body.
    #[expect(
        clippy::needless_pass_by_value,
        reason = "takes the error by value to be used as `map_err(UploadError::multipart)`"
    )]
    fn multipart(error: MultipartError) -> Self {
        Self::ReadMultipartBody {
            source: MultipartBodyError {
                message: error.body_text(),
            },
        }
    }

    /// The error for a request whose body is no multipart body.
    #[expect(
        clippy::needless_pass_by_value,
        reason = "takes the rejection by value to be used as `map_err(UploadError::not_multipart)`"
    )]
    fn not_multipart(rejection: MultipartRejection) -> Self {
        Self::ReadMultipartBody {
            source: MultipartBodyError {
                message: rejection.body_text(),
            },
        }
    }
}

pub(crate) fn init_upload_routes<C>(filter: &RouteFilter) -> OpenApiRouter<AppState<C>>
where
    C: ApplicationContext,
    C::Session: FromRequestParts<AppState<C>> + Send,
{
    let upload_routes = routes!(OpenApiRouter::new(), filter, upload_handler)
        // uploads have no size limit; files are streamed to disk, not held in memory
        .layer(DefaultBodyLimit::disable());

    routes!(
        upload_routes,
        filter,
        list_upload_files_handler,
        list_upload_file_layers_handler,
    )
}

struct FileUploadRequest;

impl ToSchema for FileUploadRequest {}

impl PartialSchema for FileUploadRequest {
    fn schema() -> utoipa::openapi::RefOr<utoipa::openapi::Schema> {
        use utoipa::openapi::schema::{
            ArrayBuilder, KnownFormat, ObjectBuilder, SchemaFormat, SchemaType, Type,
        };
        ObjectBuilder::new()
            .property(
                "files[]",
                ArrayBuilder::new().items(
                    ObjectBuilder::new()
                        .schema_type(SchemaType::Type(Type::String))
                        .format(Some(SchemaFormat::KnownFormat(KnownFormat::Binary))),
                ),
            )
            .required("files[]")
            .into()
    }
}

/// Uploads files.
#[utoipa::path(
    tag = "Uploads",
    post,
    path = "/upload",
    request_body(content = inline(FileUploadRequest), content_type = "multipart/form-data"),
    responses(
        (status = 200, response = crate::api::model::responses::IdResponse::<UploadId>)
    ),
    security(
        ("session_token" = [])
    )
)]
async fn upload_handler<C: ApplicationContext>(
    session: C::Session,
    State(AppState { app_ctx, .. }): State<AppState<C>>,
    multipart: Result<Multipart, MultipartRejection>,
) -> Result<axum::Json<IdResponse<UploadId>>> {
    let mut body = multipart.map_err(UploadError::not_multipart)?;

    let upload_id = UploadId::new();

    let root = upload_id.root_path()?;

    fs::create_dir_all(&root)
        .await
        .context(upload_error::CreateUploadDirectory { path: &root })?;

    let mut files: Vec<FileUpload> = vec![];
    while let Some(mut field) = body.next_field().await.map_err(UploadError::multipart)? {
        let file_name = field
            .file_name()
            .ok_or(error::Error::UploadFieldMissingFileName)?
            .to_owned();

        let path = root.join(&file_name);
        let byte_size = write_uploaded_file(&mut field, &path).await?;

        files.push(FileUpload {
            id: FileId::new(),
            name: file_name,
            byte_size,
        });
    }

    app_ctx
        .session_context(session)
        .db()
        .create_upload(Upload {
            id: upload_id,
            files,
        })
        .await?;

    Ok(axum::Json(IdResponse::from(upload_id)))
}

/// Writes the content of the multipart `field` to the file at `path` and returns its size in
/// bytes.
async fn write_uploaded_file(
    field: &mut Field<'_>,
    path: &std::path::Path,
) -> Result<u64, UploadError> {
    let mut file = fs::File::create(path)
        .await
        .context(upload_error::WriteUploadedFile { path })?;

    let mut byte_size = 0_u64;
    while let Some(bytes) = field.chunk().await.map_err(UploadError::multipart)? {
        file.write_all(&bytes)
            .await
            .context(upload_error::WriteUploadedFile { path })?;
        byte_size += bytes.len() as u64;
    }
    file.flush()
        .await
        .context(upload_error::WriteUploadedFile { path })?;

    Ok(byte_size)
}

#[derive(Deserialize, Serialize, ToSchema, ToResponse)]
pub struct UploadFilesResponse {
    files: Vec<String>,
}

/// List the files of on upload.
#[utoipa::path(
    tag = "Uploads",
    get,
    path = "/uploads/{upload_id}/files",
    responses(
        (status = 200, description = "Files of the upload", body = UploadFilesResponse,
            example = json!({"files": ["file1", "file2"]}))
    ),
    params(
        ("upload_id" = UploadId, description = "Upload id"),
    ),
    security(
        ("session_token" = [])
    )
)]
async fn list_upload_files_handler(Path(upload_id): Path<UploadId>) -> Result<impl IntoResponse> {
    let root = upload_id.root_path()?;

    let files = list_files(&root)
        .await
        .map_err(|source| list_upload_files_error(upload_id, source))?;

    Ok(axum::Json(UploadFilesResponse { files }))
}

/// The error of listing the files of `upload_id`: an upload without a directory is answered like
/// an upload that the user may not access.
fn list_upload_files_error(upload_id: UploadId, source: std::io::Error) -> Error {
    if source.kind() == std::io::ErrorKind::NotFound {
        Error::UnknownUploadId
    } else {
        UploadError::ListUploadFiles { upload_id, source }.into()
    }
}

/// The names of the files in the directory `root`.
async fn list_files(root: &std::path::Path) -> std::io::Result<Vec<String>> {
    let mut entries = fs::read_dir(root).await?;

    let mut files = Vec::new();
    while let Some(entry) = entries.next_entry().await? {
        if entry.path().is_file() {
            files.push(entry.file_name().to_string_lossy().to_string());
        }
    }

    Ok(files)
}

#[derive(Deserialize, Serialize, ToSchema, ToResponse)]
pub struct UploadFileLayersResponse {
    layers: Vec<String>,
}

/// List the layers of on uploaded file.
#[utoipa::path(
    tag = "Uploads",
    get,
    path = "/uploads/{upload_id}/files/{file_name}/layers",
    responses(
        (status = 200, description = "Layers of the upload file", body = UploadFileLayersResponse,
             example = json!({"layers": ["layer1", "layer2"]}))
    ),
    params(
        ("upload_id" = UploadId, description = "Upload id"),
        ("file_name" = String, description = "File name")
    ),
    security(
        ("session_token" = [])
    )
)]
async fn list_upload_file_layers_handler(
    Path((upload_id, file_name)): Path<(UploadId, String)>,
) -> Result<impl IntoResponse> {
    let root = upload_id.root_path()?;
    ensure_upload_exists(upload_id, &root).await?;
    let file_path = path_with_base_path(&root, std::path::Path::new(&file_name))?;

    let layers = crate::util::spawn_blocking(move || {
        let dataset = gdal_open_dataset(&file_path)?;

        // TODO: hide system/internal layer like "layer_styles"
        Result::<_, Error>::Ok(dataset.layers().map(|l| l.name()).collect::<Vec<_>>())
    })
    .await??;

    Ok(axum::Json(UploadFileLayersResponse { layers }))
}

/// Answers an upload without a directory like an upload that the user may not access, as
/// [`list_upload_files_handler`] does.
async fn ensure_upload_exists(upload_id: UploadId, root: &std::path::Path) -> Result<()> {
    match fs::metadata(root).await {
        Ok(_) => Ok(()),
        Err(source) if source.kind() == std::io::ErrorKind::NotFound => Err(Error::UnknownUploadId),
        Err(source) => Err(UploadError::AccessUploadDirectory { upload_id, source }.into()),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::api::model::responses::ProblemDetails;
    use crate::contexts::PostgresContext;
    use crate::contexts::Session;
    use crate::ge_context;
    use crate::users::UserAuth;
    use crate::util::tests::{Bearer, TestRequest, read_body_json_as};
    use crate::util::tests::{SetMultipartBody, TestDataUploads, send_test_request};
    use axum::http::header;
    use geoengine_error::ClassifiedError;
    use tokio_postgres::NoTls;

    #[ge_context::test]
    async fn it_uploads_files_larger_than_the_default_body_limit(app_ctx: PostgresContext<NoTls>) {
        let mut test_data = TestDataUploads::default(); // remember created folder and remove them on drop

        let session = app_ctx.create_anonymous_session().await.unwrap();

        let content = vec![b'x'; 3 * 1024 * 1024];
        let req = TestRequest::post()
            .uri("/upload")
            .append_header((header::AUTHORIZATION, Bearer::new(session.id().to_string())))
            .set_multipart(vec![("large.txt", content.clone())]);
        let res = send_test_request(req, app_ctx).await;

        assert_eq!(res.status(), 200, "{res:?}");
        let upload: IdResponse<UploadId> = read_body_json_as(res).await;
        test_data.uploads.push(upload.id);

        let file = upload.id.root_path().unwrap().join("large.txt");
        assert_eq!(std::fs::read(file).unwrap(), content);
    }

    #[ge_context::test]
    async fn it_rejects_bodies_that_are_not_multipart(app_ctx: PostgresContext<NoTls>) {
        let session = app_ctx.create_anonymous_session().await.unwrap();

        for content_type in [None, Some("application/json"), Some("multipart/form-data")] {
            let mut req = TestRequest::post()
                .uri("/upload")
                .append_header((header::AUTHORIZATION, Bearer::new(session.id().to_string())))
                .set_payload("files");
            if let Some(content_type) = content_type {
                req = req.append_header((header::CONTENT_TYPE, content_type));
            }
            let res = send_test_request(req, app_ctx.clone()).await;

            // the reason of the multipart extractor tells the user what is wrong with the body
            ProblemDetails::assert_with_causes(
                res,
                400,
                "read-multipart-body",
                "Cannot read the uploaded files from the multipart body",
                &["Invalid `boundary` for `multipart/form-data` request"],
            )
            .await;
        }
    }

    #[ge_context::test]
    async fn upload(app_ctx: PostgresContext<NoTls>) {
        let mut test_data = TestDataUploads::default(); // remember created folder and remove them on drop

        let session = app_ctx.create_anonymous_session().await.unwrap();

        let session_id = session.id();

        let body = vec![("bar.txt", "bar"), ("foo.txt", "foo")];

        let req = TestRequest::post()
            .uri("/upload")
            .append_header((header::AUTHORIZATION, Bearer::new(session_id.to_string())))
            .set_multipart(body);

        let res = send_test_request(req, app_ctx.clone()).await;

        assert_eq!(res.status(), 200);

        let upload: IdResponse<UploadId> = read_body_json_as(res).await;
        test_data.uploads.push(upload.id);

        let root = upload.id.root_path().unwrap();
        assert!(root.join("foo.txt").exists() && root.join("bar.txt").exists());

        let req = TestRequest::get()
            .uri(&format!("/uploads/{}/files", upload.id))
            .append_header((header::AUTHORIZATION, Bearer::new(session_id.to_string())));

        let res = send_test_request(req, app_ctx).await;

        assert_eq!(res.status(), 200);

        let mut files: UploadFilesResponse = read_body_json_as(res).await;
        files.files.sort();

        assert_eq!(
            files.files,
            vec!["bar.txt".to_string(), "foo.txt".to_string()]
        );
    }

    #[ge_context::test]
    async fn it_answers_an_unknown_upload_like_an_inaccessible_one(
        app_ctx: PostgresContext<NoTls>,
    ) {
        let session = app_ctx.create_anonymous_session().await.unwrap();

        let req = TestRequest::get()
            .uri(&format!("/uploads/{}/files", UploadId::new()))
            .append_header((header::AUTHORIZATION, Bearer::new(session.id().to_string())));
        let res = send_test_request(req, app_ctx).await;

        assert_eq!(res.status(), 404);
        let problem: ProblemDetails = read_body_json_as(res).await;
        let inaccessible = crate::util::problem::Problem::from_error(&Error::UnknownUploadId)
            .details(problem.request_id);
        assert_eq!(problem, inaccessible);
    }

    #[ge_context::test]
    async fn it_answers_the_layers_of_an_unknown_upload_like_an_inaccessible_upload(
        app_ctx: PostgresContext<NoTls>,
    ) {
        let session = app_ctx.create_anonymous_session().await.unwrap();

        let req = TestRequest::get()
            .uri(&format!(
                "/uploads/{}/files/file.gpkg/layers",
                UploadId::new()
            ))
            .append_header((header::AUTHORIZATION, Bearer::new(session.id().to_string())));
        let res = send_test_request(req, app_ctx).await;

        assert_eq!(res.status(), 404);
        let problem: ProblemDetails = read_body_json_as(res).await;
        let inaccessible = crate::util::problem::Problem::from_error(&Error::UnknownUploadId)
            .details(problem.request_id);
        assert_eq!(problem, inaccessible);
    }

    #[tokio::test]
    async fn it_keeps_other_errors_of_listing_upload_files_internal() {
        let error = list_upload_files_error(
            UploadId::new(),
            std::io::Error::from(std::io::ErrorKind::PermissionDenied),
        );

        assert_eq!(error.kind(), geoengine_error::ErrorKind::Internal);
    }

    #[ge_context::test]
    async fn it_lists_layers(app_ctx: PostgresContext<NoTls>) {
        let mut test_data = TestDataUploads::default(); // remember created folder and remove them on drop

        let session = app_ctx.create_anonymous_session().await.unwrap();

        let session_id = session.id();

        let files =
            vec![geoengine_datatypes::test_data!("vector/data/two_layers.gpkg").to_path_buf()];

        let req = TestRequest::post()
            .uri("/upload")
            .append_header((header::AUTHORIZATION, Bearer::new(session_id.to_string())))
            .set_multipart_files(&files);

        let res = send_test_request(req, app_ctx.clone()).await;

        assert_eq!(res.status(), 200);

        let upload: IdResponse<UploadId> = read_body_json_as(res).await;
        test_data.uploads.push(upload.id);

        let req = TestRequest::get()
            .uri(&format!(
                "/uploads/{}/files/two_layers.gpkg/layers",
                upload.id
            ))
            .append_header((header::AUTHORIZATION, Bearer::new(session_id.to_string())));

        let res = send_test_request(req, app_ctx).await;

        assert_eq!(res.status(), 200);

        let layers: UploadFileLayersResponse = read_body_json_as(res).await;

        assert_eq!(
            layers.layers,
            vec![
                "points_with_time".to_string(),
                "points_with_time_and_more".to_string(),
                "layer_styles".to_string() // TOOO: remove once internal/system layers are hidden
            ]
        );
    }
}
