use crate::api::model::responses::IdResponse;
use crate::contexts::{ApplicationContext, SessionContext};
use crate::datasets::upload::{FileId, FileUpload, Upload, UploadDb, UploadId, UploadRootPath};
use crate::error::Result;
use crate::error::{self, Error};
use crate::util::extractors::Path;
use crate::util::path_with_base_path;
use crate::util::server::AppState;
use axum::Router;
use axum::extract::{DefaultBodyLimit, FromRequest, FromRequestParts, Multipart, Request, State};
use axum::http::header;
use axum::response::IntoResponse;
use axum::routing::{get, post};
use gdal::vector::LayerAccess;
use geoengine_datatypes::util::Identifier;
use geoengine_operators::util::gdal::gdal_open_dataset;
use serde::{Deserialize, Serialize};
use snafu::ResultExt;
use tokio::{fs, io::AsyncWriteExt};
use utoipa::{PartialSchema, ToResponse, ToSchema};

pub(crate) fn init_upload_routes<C>() -> Router<AppState<C>>
where
    C: ApplicationContext,
    C::Session: FromRequestParts<AppState<C>> + Send,
{
    Router::new()
        .route(
            "/upload",
            // uploads have no size limit, as with actix
            post(upload_handler::<C>).layer(DefaultBodyLimit::disable()),
        )
        .route("/uploads/{upload_id}/files", get(list_upload_files_handler))
        .route(
            "/uploads/{upload_id}/files/{file_name}/layers",
            get(list_upload_file_layers_handler),
        )
}

/// The multipart body of `request`. A `Content-Type` that is not multipart is reported with the
/// messages of actix.
async fn multipart_body(request: Request) -> Result<Multipart> {
    let reason = match request.headers().get(header::CONTENT_TYPE) {
        None => Some("Could not find Content-Type header"),
        Some(value) => match value
            .to_str()
            .ok()
            .and_then(|v| v.parse::<mime::Mime>().ok())
        {
            None => Some("Could not parse Content-Type header"),
            Some(mime) if mime.type_() != mime::MULTIPART => {
                Some("Parsed Content-Type did not have 'multipart' top-level media type")
            }
            Some(mime) if mime.get_param(mime::BOUNDARY).is_none() => {
                Some("Multipart boundary is not found")
            }
            Some(_) => None,
        },
    };
    if let Some(reason) = reason {
        return Err(Error::Multipart {
            reason: reason.to_string(),
        });
    }

    Multipart::from_request(request, &())
        .await
        .map_err(|rejection| Error::Multipart {
            reason: rejection.body_text(),
        })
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
    request: Request,
) -> Result<axum::Json<IdResponse<UploadId>>> {
    let mut body = multipart_body(request).await?;

    let upload_id = UploadId::new();

    let root = upload_id.root_path()?;

    fs::create_dir_all(&root).await.context(error::Io)?;

    let mut files: Vec<FileUpload> = vec![];
    while let Some(mut field) = body.next_field().await? {
        let file_name = field
            .file_name()
            .ok_or(error::Error::UploadFieldMissingFileName)?
            .to_owned();

        let file_id = FileId::new();
        let mut file = fs::File::create(root.join(&file_name))
            .await
            .context(error::Io)?;

        let mut byte_size = 0_u64;
        while let Some(bytes) = field.chunk().await? {
            file.write_all(&bytes).await.context(error::Io)?;
            byte_size += bytes.len() as u64;
        }
        file.flush().await.context(error::Io)?;

        files.push(FileUpload {
            id: file_id,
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

    let mut entries = fs::read_dir(root).await?;

    let mut files = Vec::new();

    while let Some(entry) = entries.next_entry().await? {
        if entry.path().is_file() {
            files.push(entry.file_name().to_string_lossy().to_string());
        }
    }

    Ok(axum::Json(UploadFilesResponse { files }))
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
    let file_path = path_with_base_path(&upload_id.root_path()?, std::path::Path::new(&file_name))?;

    let layers = crate::util::spawn_blocking(move || {
        let dataset = gdal_open_dataset(&file_path)?;

        // TODO: hide system/internal layer like "layer_styles"
        Result::<_, Error>::Ok(dataset.layers().map(|l| l.name()).collect::<Vec<_>>())
    })
    .await??;

    Ok(axum::Json(UploadFileLayersResponse { layers }))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::api::model::responses::ErrorResponse;
    use crate::contexts::PostgresContext;
    use crate::contexts::Session;
    use crate::ge_context;
    use crate::users::UserAuth;
    use crate::util::tests::{Bearer, TestRequest, read_body_json_as};
    use crate::util::tests::{SetMultipartBody, TestDataUploads, send_test_request};
    use axum::http::header;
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
    async fn it_rejects_bodies_that_are_not_multipart_like_actix(app_ctx: PostgresContext<NoTls>) {
        let session = app_ctx.create_anonymous_session().await.unwrap();

        for (content_type, reason) in [
            (None, "Could not find Content-Type header"),
            (
                Some("application/json"),
                "Parsed Content-Type did not have 'multipart' top-level media type",
            ),
            (
                Some("multipart/form-data"),
                "Multipart boundary is not found",
            ),
        ] {
            let mut req = TestRequest::post()
                .uri("/upload")
                .append_header((header::AUTHORIZATION, Bearer::new(session.id().to_string())))
                .set_payload("files");
            if let Some(content_type) = content_type {
                req = req.append_header((header::CONTENT_TYPE, content_type));
            }
            let res = send_test_request(req, app_ctx.clone()).await;

            ErrorResponse::assert(
                res,
                400,
                "Multipart",
                &format!("Failed loading multipart body: {reason}"),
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
