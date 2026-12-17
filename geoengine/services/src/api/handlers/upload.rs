use crate::api::model::responses::IdResponse;
use crate::contexts::{ApplicationContext, SessionContext};
use crate::datasets::upload::{
    FileId, FileUpload, Upload, UploadDb, UploadFileName, UploadId, UploadRootPath,
};
use crate::error::Result;
use crate::error::{self, Error};
use crate::util::extractors::Path;
use crate::util::path_with_base_path;
use crate::util::route_filter::RouteFilter;
use crate::util::server::AppState;
use crate::util::server::routes;
use axum::extract::multipart::MultipartRejection;
use axum::extract::{DefaultBodyLimit, FromRequestParts, Multipart, State};
use axum::response::IntoResponse;
use gdal::vector::LayerAccess;
use geoengine_datatypes::util::Identifier;
use geoengine_operators::util::gdal::gdal_open_dataset;
use serde::{Deserialize, Serialize};
use snafu::ResultExt;
use tokio::{fs, io::AsyncWriteExt};
use utoipa::{PartialSchema, ToResponse, ToSchema};
use utoipa_axum::router::OpenApiRouter;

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
    let body = multipart.map_err(|rejection| Error::Multipart {
        reason: rejection.body_text(),
    })?;

    let upload_id = UploadId::new();

    let root = upload_id.root_path()?;

    fs::create_dir_all(&root).await.context(error::Io)?;

    if let Err(error) =
        store_upload(&app_ctx.session_context(session), upload_id, &root, body).await
    {
        remove_upload_dir(&root).await;
        return Err(error);
    }

    Ok(axum::Json(IdResponse::from(upload_id)))
}

/// Writes the files of the multipart `body` into `root` and registers them as upload `upload_id`.
async fn store_upload<S: SessionContext>(
    session_ctx: &S,
    upload_id: UploadId,
    root: &std::path::Path,
    mut body: Multipart,
) -> Result<()> {
    let mut files: Vec<FileUpload> = vec![];
    while let Some(mut field) = body.next_field().await? {
        let file_name = UploadFileName::try_from(
            field
                .file_name()
                .ok_or(error::Error::UploadFieldMissingFileName)?
                .to_owned(),
        )?;
        let file_path = path_with_base_path(root, file_name.as_ref())?;

        let file_id = FileId::new();
        let mut file = fs::File::create(file_path).await.context(error::Io)?;

        let mut byte_size = 0_u64;
        while let Some(bytes) = field.chunk().await? {
            file.write_all(&bytes).await.context(error::Io)?;
            byte_size += bytes.len() as u64;
        }
        file.flush().await.context(error::Io)?;

        files.push(FileUpload {
            id: file_id,
            name: file_name.into(),
            byte_size,
        });
    }

    session_ctx
        .db()
        .create_upload(Upload {
            id: upload_id,
            files,
        })
        .await
}

/// Removes the directory of an upload that could not be stored.
async fn remove_upload_dir(root: &std::path::Path) {
    if let Err(error) = fs::remove_dir_all(root).await {
        tracing::warn!(%error, path = %root.display(), "removing the directory of a failed upload failed");
    }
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
async fn list_upload_files_handler<C: ApplicationContext>(
    session: C::Session,
    State(AppState { app_ctx, .. }): State<AppState<C>>,
    Path(upload_id): Path<UploadId>,
) -> Result<impl IntoResponse> {
    let upload = app_ctx
        .session_context(session)
        .db()
        .load_upload(upload_id)
        .await?;
    let root = upload.id.root_path()?;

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
async fn list_upload_file_layers_handler<C: ApplicationContext>(
    session: C::Session,
    State(AppState { app_ctx, .. }): State<AppState<C>>,
    Path((upload_id, file_name)): Path<(UploadId, UploadFileName)>,
) -> Result<impl IntoResponse> {
    let upload = app_ctx
        .session_context(session)
        .db()
        .load_upload(upload_id)
        .await?;
    let file_path = path_with_base_path(&upload.id.root_path()?, file_name.as_ref())?;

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
    use crate::config::{self, get_config_element};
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

            ErrorResponse::assert(
                res,
                400,
                "Multipart",
                "Failed loading multipart body: Invalid `boundary` for `multipart/form-data` request",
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

    async fn assert_invalid_upload_file_name(
        res: crate::util::tests::TestResponse,
        file_name: &str,
    ) {
        let expected = Error::InvalidUploadFileName {
            file_name: file_name.to_string(),
        };
        ErrorResponse::assert(res, 400, "InvalidUploadFileName", &expected.to_string()).await;
    }

    #[ge_context::test]
    async fn it_rejects_upload_file_names_with_path_components(app_ctx: PostgresContext<NoTls>) {
        let session = app_ctx.create_anonymous_session().await.unwrap();
        let session_id = session.id();

        let upload_root = get_config_element::<config::Upload>().unwrap().path;
        let unique_name = format!("{}.txt", uuid::Uuid::new_v4());
        let parent_relative_name = format!("../{unique_name}");
        let parent_relative_target = upload_root.join(&unique_name);

        let other_dir = tempfile::tempdir().unwrap();
        let absolute_target = other_dir.path().join("foo.txt");
        let absolute_name = absolute_target.to_str().unwrap().to_string();

        for (file_name, target) in [
            (&parent_relative_name, &parent_relative_target),
            (&absolute_name, &absolute_target),
        ] {
            let req = TestRequest::post()
                .uri("/upload")
                .append_header((header::AUTHORIZATION, Bearer::new(session_id.to_string())))
                .set_multipart(vec![(file_name.as_str(), "foo")]);

            let res = send_test_request(req, app_ctx.clone()).await;

            assert_invalid_upload_file_name(res, file_name).await;
            assert!(!target.exists(), "{} should not exist", target.display());
        }
    }

    #[ge_context::test]
    async fn it_rejects_invalid_file_name_when_listing_layers(app_ctx: PostgresContext<NoTls>) {
        let session = app_ctx.create_anonymous_session().await.unwrap();
        let upload_id = UploadId::new();

        let layers_request = |file_name: &str| {
            TestRequest::get()
                .uri(&format!("/uploads/{upload_id}/files/{file_name}/layers"))
                .append_header((header::AUTHORIZATION, Bearer::new(session.id().to_string())))
        };

        // a valid name reaches the handler, which fails because the upload does not exist
        let res = send_test_request(layers_request("ab"), app_ctx.clone()).await;
        assert_eq!(res.status(), 400);

        // an invalid name is rejected by the path extractor
        let res = send_test_request(layers_request("a%5Cb"), app_ctx).await;
        ErrorResponse::assert(res, 404, "NotFound", "Not Found").await;
    }

    #[ge_context::test]
    async fn it_removes_the_upload_directory_of_a_rejected_upload(app_ctx: PostgresContext<NoTls>) {
        let session = app_ctx.create_anonymous_session().await.unwrap();

        let valid_name = format!("{}.txt", uuid::Uuid::new_v4());

        let req = TestRequest::post()
            .uri("/upload")
            .append_header((header::AUTHORIZATION, Bearer::new(session.id().to_string())))
            .set_multipart(vec![(valid_name.as_str(), "foo"), ("a/b.txt", "bar")]);

        let res = send_test_request(req, app_ctx).await;
        assert_eq!(res.status(), 400);

        // the valid file was written before the invalid name was rejected
        let upload_root = get_config_element::<config::Upload>().unwrap().path;
        let leftover = std::fs::read_dir(upload_root)
            .unwrap()
            .filter_map(Result::ok)
            .find(|upload_dir| upload_dir.path().join(&valid_name).exists());
        assert!(
            leftover.is_none(),
            "upload directory was not removed: {leftover:?}"
        );
    }

    #[ge_context::test]
    async fn it_lists_upload_files_only_for_the_owner(app_ctx: PostgresContext<NoTls>) {
        let mut test_data = TestDataUploads::default(); // remember created folder and remove them on drop

        let owner = app_ctx.create_anonymous_session().await.unwrap();
        let other = app_ctx.create_anonymous_session().await.unwrap();

        let files =
            vec![geoengine_datatypes::test_data!("vector/data/two_layers.gpkg").to_path_buf()];
        let req = TestRequest::post()
            .uri("/upload")
            .append_header((header::AUTHORIZATION, Bearer::new(owner.id().to_string())))
            .set_multipart_files(&files);
        let res = send_test_request(req, app_ctx.clone()).await;
        assert_eq!(res.status(), 200);
        let upload: IdResponse<UploadId> = read_body_json_as(res).await;
        test_data.uploads.push(upload.id);

        for uri in [
            format!("/uploads/{}/files", upload.id),
            format!("/uploads/{}/files/two_layers.gpkg/layers", upload.id),
        ] {
            let without_session = TestRequest::get().uri(&uri);
            let res = send_test_request(without_session, app_ctx.clone()).await;
            assert_eq!(res.status(), 401, "{uri} without session");

            let as_other_user = TestRequest::get()
                .uri(&uri)
                .append_header((header::AUTHORIZATION, Bearer::new(other.id().to_string())));
            let res = send_test_request(as_other_user, app_ctx.clone()).await;
            assert_eq!(res.status(), 400, "{uri} as other user");

            let as_owner = TestRequest::get()
                .uri(&uri)
                .append_header((header::AUTHORIZATION, Bearer::new(owner.id().to_string())));
            let res = send_test_request(as_owner, app_ctx.clone()).await;
            assert_eq!(res.status(), 200, "{uri} as owner");
        }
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
