use crate::api::model::responses::IdResponse;
use crate::contexts::{ApplicationContext, SessionContext};
use crate::datasets::upload::{FileId, FileUpload, Upload, UploadDb, UploadId, UploadRootPath};
use crate::error::Result;
use crate::error::{self, Error};
use crate::util::path_with_base_path;
use actix_multipart::{Field, Multipart, MultipartError};
use actix_web::{FromRequest, Responder, web};
use futures::StreamExt;
use gdal::vector::LayerAccess;
use geoengine_datatypes::util::Identifier;
use geoengine_error::ClassifiedError;
use geoengine_operators::util::gdal::gdal_open_dataset;
use serde::{Deserialize, Serialize};
use snafu::{ResultExt, Snafu};
use std::path::{Path, PathBuf};
use tokio::{fs, io::AsyncWriteExt};
use utoipa::{PartialSchema, ToResponse, ToSchema};

/// Errors while files are uploaded or the files of an upload are listed.
#[derive(Debug, Snafu, ClassifiedError)]
#[snafu(context(suffix(false)), visibility(pub(crate)), module(upload_error))]
#[classify(strict)]
pub enum UploadError {
    #[snafu(display("Cannot create the upload directory '{}'", path.display()))]
    #[classify(internal)]
    CreateUploadDirectory {
        path: PathBuf,
        source: std::io::Error,
    },

    /// The multipart body of the request is malformed or incomplete.
    #[snafu(display("Cannot read the uploaded files from the multipart body"))]
    #[classify(invalid_input, caused_by)]
    ReadMultipartBody { source: MultipartBodyError },

    #[snafu(display("Cannot write the uploaded file '{}'", path.display()))]
    #[classify(internal)]
    WriteUploadedFile {
        path: PathBuf,
        source: std::io::Error,
    },

    #[snafu(display("Cannot list the files of the upload {upload_id}"))]
    #[classify(internal)]
    ListUploadFiles {
        upload_id: UploadId,
        source: std::io::Error,
    },

    #[snafu(display("Cannot access the directory of the upload {upload_id}"))]
    #[classify(internal)]
    AccessUploadDirectory {
        upload_id: UploadId,
        source: std::io::Error,
    },
}

/// What is wrong with the multipart body of an upload.
///
/// It keeps the message of the [`MultipartError`], since that error is not `Send`.
/// The message is public, since it tells the user what is wrong with the upload.
#[derive(Debug, Snafu, ClassifiedError)]
#[snafu(display("{message}"))]
#[classify(invalid_input, public_message)]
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
                message: error.to_string(),
            },
        }
    }
}

pub(crate) fn init_upload_routes<C>(cfg: &mut web::ServiceConfig)
where
    C: ApplicationContext,
    C::Session: FromRequest,
{
    cfg.service(web::resource("/upload").route(web::post().to(upload_handler::<C>)))
        .service(
            web::resource("/uploads/{upload_id}/files")
                .route(web::get().to(list_upload_files_handler)),
        )
        .service(
            web::resource("/uploads/{upload_id}/files/{file_name}/layers")
                .route(web::get().to(list_upload_file_layers_handler)),
        );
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
    app_ctx: web::Data<C>,
    mut body: Multipart,
) -> Result<web::Json<IdResponse<UploadId>>> {
    let upload_id = UploadId::new();

    let root = upload_id.root_path()?;

    fs::create_dir_all(&root)
        .await
        .context(upload_error::CreateUploadDirectory { path: &root })?;

    let mut files: Vec<FileUpload> = vec![];
    while let Some(item) = body.next().await {
        let mut field = item.map_err(UploadError::multipart)?;
        let file_name = field
            .content_disposition()
            .ok_or(error::Error::UploadFieldMissingFileName)?
            .get_filename()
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

    Ok(web::Json(IdResponse::from(upload_id)))
}

/// Writes the content of the multipart `field` to the file at `path` and returns its size in
/// bytes.
async fn write_uploaded_file(field: &mut Field, path: &Path) -> Result<u64, UploadError> {
    let mut file = fs::File::create(path)
        .await
        .context(upload_error::WriteUploadedFile { path })?;

    let mut byte_size = 0_u64;
    while let Some(chunk) = field.next().await {
        let bytes = chunk.map_err(UploadError::multipart)?;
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
async fn list_upload_files_handler(upload_id: web::Path<UploadId>) -> Result<impl Responder> {
    let upload_id = upload_id.into_inner();
    let root = upload_id.root_path()?;

    let files = list_files(&root)
        .await
        .map_err(|source| list_upload_files_error(upload_id, source))?;

    Ok(web::Json(UploadFilesResponse { files }))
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
async fn list_files(root: &Path) -> std::io::Result<Vec<String>> {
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
    path: web::Path<(UploadId, String)>,
) -> Result<impl Responder> {
    let (upload_id, file_name) = path.into_inner();
    let root = upload_id.root_path()?;
    ensure_upload_exists(upload_id, &root).await?;
    let file_path = path_with_base_path(&root, Path::new(&file_name))?;

    let layers = crate::util::spawn_blocking(move || {
        let dataset = gdal_open_dataset(&file_path)?;

        // TODO: hide system/internal layer like "layer_styles"
        Result::<_, Error>::Ok(dataset.layers().map(|l| l.name()).collect::<Vec<_>>())
    })
    .await??;

    Ok(web::Json(UploadFileLayersResponse { layers }))
}

/// Answers an upload without a directory like an upload that the user may not access, as
/// [`list_upload_files_handler`] does.
async fn ensure_upload_exists(upload_id: UploadId, root: &Path) -> Result<()> {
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
    use crate::util::tests::{SetMultipartBody, TestDataUploads, send_test_request};
    use actix_web::{http::header, test};
    use actix_web_httpauth::headers::authorization::Bearer;
    use tokio_postgres::NoTls;

    #[tokio::test]
    async fn it_tells_the_user_why_the_multipart_body_cannot_be_read() {
        let error = Error::from(UploadError::multipart(MultipartError::Incomplete));

        let problem = crate::util::problem::Problem::from_error(&error);
        let details = problem.details(uuid::Uuid::nil());

        assert_eq!(problem.status(), actix_web::http::StatusCode::BAD_REQUEST);
        assert_eq!(
            details.detail,
            "Cannot read the uploaded files from the multipart body"
        );
        assert_eq!(details.causes, ["Multipart stream is incomplete"]);
    }

    #[ge_context::test]
    async fn upload(app_ctx: PostgresContext<NoTls>) {
        let mut test_data = TestDataUploads::default(); // remember created folder and remove them on drop

        let session = app_ctx.create_anonymous_session().await.unwrap();

        let session_id = session.id();

        let body = vec![("bar.txt", "bar"), ("foo.txt", "foo")];

        let req = test::TestRequest::post()
            .uri("/upload")
            .append_header((header::AUTHORIZATION, Bearer::new(session_id.to_string())))
            .set_multipart(body);

        let res = send_test_request(req, app_ctx.clone()).await;

        assert_eq!(res.status(), 200);

        let upload: IdResponse<UploadId> = test::read_body_json(res).await;
        test_data.uploads.push(upload.id);

        let root = upload.id.root_path().unwrap();
        assert!(root.join("foo.txt").exists() && root.join("bar.txt").exists());

        let req = test::TestRequest::get()
            .uri(&format!("/uploads/{}/files", upload.id))
            .append_header((header::AUTHORIZATION, Bearer::new(session_id.to_string())));

        let res = send_test_request(req, app_ctx).await;

        assert_eq!(res.status(), 200);

        let mut files: UploadFilesResponse = test::read_body_json(res).await;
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

        let req = test::TestRequest::get()
            .uri(&format!("/uploads/{}/files", UploadId::new()))
            .append_header((header::AUTHORIZATION, Bearer::new(session.id().to_string())));
        let res = send_test_request(req, app_ctx).await;

        assert_eq!(res.status(), 404);
        let problem: ProblemDetails = test::read_body_json(res).await;
        let inaccessible = crate::util::problem::Problem::from_error(&Error::UnknownUploadId)
            .details(problem.request_id);
        assert_eq!(problem, inaccessible);
    }

    #[ge_context::test]
    async fn it_answers_the_layers_of_an_unknown_upload_like_an_inaccessible_upload(
        app_ctx: PostgresContext<NoTls>,
    ) {
        let session = app_ctx.create_anonymous_session().await.unwrap();

        let req = test::TestRequest::get()
            .uri(&format!(
                "/uploads/{}/files/file.gpkg/layers",
                UploadId::new()
            ))
            .append_header((header::AUTHORIZATION, Bearer::new(session.id().to_string())));
        let res = send_test_request(req, app_ctx).await;

        assert_eq!(res.status(), 404);
        let problem: ProblemDetails = test::read_body_json(res).await;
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

        let req = actix_web::test::TestRequest::post()
            .uri("/upload")
            .append_header((header::AUTHORIZATION, Bearer::new(session_id.to_string())))
            .set_multipart_files(&files);

        let res = send_test_request(req, app_ctx.clone()).await;

        assert_eq!(res.status(), 200);

        let upload: IdResponse<UploadId> = test::read_body_json(res).await;
        test_data.uploads.push(upload.id);

        let req = test::TestRequest::get()
            .uri(&format!(
                "/uploads/{}/files/two_layers.gpkg/layers",
                upload.id
            ))
            .append_header((header::AUTHORIZATION, Bearer::new(session_id.to_string())));

        let res = send_test_request(req, app_ctx).await;

        assert_eq!(res.status(), 200);

        let layers: UploadFileLayersResponse = test::read_body_json(res).await;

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
