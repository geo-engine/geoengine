use crate::util::server::routes;
use axum::Router;
use axum::extract::{FromRequestParts, State};
use geoengine_datatypes::machine_learning::MlModelName;
use geoengine_operators::{
    engine::ExecutionContext, machine_learning::model_checks::check_input_output_mapping_supported,
};

use crate::{
    api::model::{
        datatypes::MlModelName as ApiMlModelName,
        responses::{ErrorResponse, ml_models::MlModelNameResponse},
        services::MlModel,
    },
    contexts::{ApplicationContext, SessionContext},
    machine_learning::{MlModelDb, MlModelListOptions, error::MachineLearningError},
    util::extractors::{Json, Path, Query},
    util::server::{AppState, error_response},
};

pub(crate) fn init_ml_routes<C>() -> Router<AppState<C>>
where
    C: ApplicationContext,
    C::Session: FromRequestParts<AppState<C>> + Send,
{
    routes!(Router::new(),
        POST "/ml/models" -> add_ml_model::<C>,
        GET "/ml/models" -> list_ml_models::<C>,
        GET "/ml/models/{model_name}" -> get_ml_model::<C>,
    )
}

impl MachineLearningError {
    /// The HTTP status code of the error response.
    pub fn status_code(&self) -> axum::http::StatusCode {
        match self {
            MachineLearningError::Postgres { .. } | MachineLearningError::Bb8 { .. } => {
                axum::http::StatusCode::INTERNAL_SERVER_ERROR
            }
            MachineLearningError::MachineLearning { source } => operator_error_status(source),
            _ => axum::http::StatusCode::BAD_REQUEST,
        }
    }
}

impl axum::response::IntoResponse for MachineLearningError {
    fn into_response(self) -> axum::response::Response {
        error_response(self.status_code(), &ErrorResponse::from(&self), &self)
    }
}

/// Faults of the inference worker or of its connection are the server's, not the request's.
fn operator_error_status(
    error: &geoengine_operators::machine_learning::MachineLearningError,
) -> axum::http::StatusCode {
    use axum::http::StatusCode;
    use geoengine_operators::machine_learning::MachineLearningError as Error;

    match error {
        Error::ModelLoading { source } => operator_error_status(source),
        Error::WorkerAnswer { status, .. } if status.as_u16() == 503 => {
            StatusCode::SERVICE_UNAVAILABLE
        }
        // a wrong key is the server's settings; other answers in 4xx reject the model
        Error::WorkerAnswer { status, .. }
            if status.is_server_error() || matches!(status.as_u16(), 401 | 403) =>
        {
            StatusCode::BAD_GATEWAY
        }
        Error::WorkerRequest { .. } | Error::InvalidWorkerAnswer { .. } => StatusCode::BAD_GATEWAY,
        Error::InvalidWorkerSettings { .. } | Error::ModelFile { .. } => {
            StatusCode::INTERNAL_SERVER_ERROR
        }
        _ => StatusCode::BAD_REQUEST,
    }
}

/// Create a new ml model.
#[utoipa::path(
    tag = "ML",
    post,
    path = "/ml/models",
    request_body = MlModel,
    responses(
        (status = 200, description = "Name of the added ML model", body = MlModelNameResponse)
    ),
    security(
        ("session_token" = [])
    )
)]

pub(crate) async fn add_ml_model<C: ApplicationContext>(
    State(state): State<AppState<C>>,
    session: C::Session,
    Json(model): Json<MlModel>,
) -> Result<axum::Json<MlModelNameResponse>, MachineLearningError> {
    let session_context = state.app_ctx.session_context(session);
    let exe_context = session_context
        .execution_context()
        .expect("Execution Context must exist");

    // convert the payload from json to apy and then to backend type
    let model: crate::machine_learning::MlModel = model.into();

    // This call also checks that the file is available!
    let ml_model_metadata = model.loading_info()?;
    // tile shapes are source-specific, so only the shape-independent part is checked here;
    // the `Onnx` operator checks the shapes against its input's tiles
    check_input_output_mapping_supported(&ml_model_metadata.metadata)?;
    // pushes the model to the inference worker, which checks that it can run it,
    // and checks the model's inputs and outputs against the metadata
    exe_context
        .inference_environment()
        .model(&ml_model_metadata)
        .await?;

    let id_and_name = session_context.db().add_model(model).await?;
    let api_name: crate::api::model::datatypes::MlModelName = id_and_name.name.into();
    Ok(axum::Json(api_name.into()))
}

/// List ml models.
#[utoipa::path(
    tag = "ML",
    get,
    path = "/ml/models",
    responses(
        (status = 200, description = "List of ML models", body = [MlModel])
    ),
    security(
        ("session_token" = [])
    )
)]

pub(crate) async fn list_ml_models<C: ApplicationContext>(
    State(state): State<AppState<C>>,
    session: C::Session,
    Query(options): Query<MlModelListOptions>,
) -> Result<axum::Json<Vec<MlModel>>, MachineLearningError> {
    let models = state
        .app_ctx
        .session_context(session)
        .db()
        .list_models(&options)
        .await?;
    let models_api = models.into_iter().map(Into::into).collect::<Vec<_>>();
    Ok(axum::Json(models_api))
}

/// Get ml model by name.
#[utoipa::path(
    tag = "ML",
    get,
    path = "/ml/models/{model_name}",
    responses(
        (status = 200, description = "The ML model", body = MlModel)
    ),
    params(
        ("model_name" = ApiMlModelName, description = "Ml Model Name")
    ),
    security(
        ("session_token" = [])
    )
)]

pub(crate) async fn get_ml_model<C: ApplicationContext>(
    State(state): State<AppState<C>>,
    session: C::Session,
    Path(model_name): Path<ApiMlModelName>,
) -> Result<axum::Json<MlModel>, MachineLearningError> {
    let model_name: MlModelName = model_name.into();

    let models = state
        .app_ctx
        .session_context(session)
        .db()
        .load_model(&model_name)
        .await?;
    let models_api = models.into();
    Ok(axum::Json(models_api))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::util::tests::{Bearer, TestRequest, read_body_json_as};
    use crate::{
        api::model::responses::IdResponse,
        contexts::{PostgresContext, Session},
        datasets::upload::UploadId,
        ge_context,
        users::UserAuth,
        util::tests::{SetMultipartBody, TestDataUploads, send_test_request},
    };
    use axum::http::header;
    use geoengine_datatypes::{machine_learning::MlTensorShape3D, raster::RasterDataType};
    use geoengine_operators::machine_learning::{
        MlModelInputDimOrder, MlModelInputNoDataHandling, MlModelMetadata,
        MlModelOutputNoDataHandling,
    };
    use tokio_postgres::NoTls;

    #[tokio::test]
    async fn it_answers_worker_faults_as_server_errors() {
        use geoengine_operators::machine_learning::MachineLearningError as Error;

        let status = |error: Error| MachineLearningError::from(error).status_code();
        let answer = |code: u16| Error::WorkerAnswer {
            status: reqwest::StatusCode::from_u16(code).unwrap(),
            message: String::new(),
        };

        assert_eq!(
            status(answer(503)),
            axum::http::StatusCode::SERVICE_UNAVAILABLE
        );
        assert_eq!(status(answer(500)), axum::http::StatusCode::BAD_GATEWAY);
        assert_eq!(status(answer(401)), axum::http::StatusCode::BAD_GATEWAY);
        assert_eq!(status(answer(400)), axum::http::StatusCode::BAD_REQUEST);
        assert_eq!(
            status(Error::ModelLoading {
                source: std::sync::Arc::new(Error::InvalidWorkerAnswer {
                    reason: String::new()
                }),
            }),
            axum::http::StatusCode::BAD_GATEWAY
        );
        assert_eq!(
            status(Error::MissingTensorOutput),
            axum::http::StatusCode::BAD_REQUEST
        );
    }

    #[ge_context::test]
    async fn it_stores_ml_models_for_application(app_ctx: PostgresContext<NoTls>) {
        let app_ctx = app_ctx.with_inference_environment(
            geoengine_operators::machine_learning::inference::InferenceEnvironment::new(
                geoengine_operators::util::test::test_inference_config(
                    &format!("http://{}", geoengine_inference_worker::test_worker()),
                    Some(geoengine_inference_worker::TEST_API_KEY),
                ),
            )
            .unwrap(),
        );

        let mut test_data = TestDataUploads::default(); // remember created folder and remove them on drop

        let session = app_ctx.create_anonymous_session().await.unwrap();
        let session_id = session.id();

        let body = vec![(
            "model.onnx",
            include_bytes!("../../../../test_data/ml/onnx/test_classification.onnx"),
        )];

        let req = TestRequest::post()
            .uri("/upload")
            .append_header((header::AUTHORIZATION, Bearer::new(session_id.to_string())))
            .set_multipart(body);

        let res = send_test_request(req, app_ctx.clone()).await;

        assert_eq!(res.status(), 200);

        let upload: IdResponse<UploadId> = read_body_json_as(res).await;
        test_data.uploads.push(upload.id);

        let model = crate::machine_learning::MlModel {
            name: MlModelName::try_new(Some(session.user.id.to_string()), "test_classification")
                .unwrap(),
            display_name: "Test Classification".to_string(),
            description: "Test Classification Model".to_string(),
            upload: upload.id,
            file_name: "model.onnx".to_string(),
            metadata: MlModelMetadata {
                input_type: RasterDataType::F32,
                output_type: RasterDataType::I64,
                input_shape: MlTensorShape3D::new_y_x_bands(1, 1, 2),
                output_shape: MlTensorShape3D::new_y_x_bands(1, 1, 1),
                input_no_data_handling: MlModelInputNoDataHandling::SkipIfNoData,
                output_no_data_handling: MlModelOutputNoDataHandling::NanIsNoData,
                output_measurement: Default::default(),
                input_dim_order: MlModelInputDimOrder::BandsLast,
            },
        };

        let api_model: MlModel = model.clone().into();
        let req = TestRequest::post()
            .uri("/ml/models")
            .append_header((header::AUTHORIZATION, Bearer::new(session_id.to_string())))
            .set_json(&api_model);

        let res = send_test_request(req, app_ctx.clone()).await;

        assert_eq!(res.status(), 200);

        let req = TestRequest::get()
            .uri("/ml/models?offset=0&limit=10")
            .append_header((header::AUTHORIZATION, Bearer::new(session_id.to_string())));

        let res = send_test_request(req, app_ctx.clone()).await;

        assert_eq!(res.status(), 200);

        let models: Vec<MlModel> = read_body_json_as(res).await;

        assert_eq!(models.len(), 1);

        assert_eq!(model, models[0].clone().into());

        let req = TestRequest::get()
            .uri(&format!("/ml/models/{}", api_model.name))
            .append_header((header::AUTHORIZATION, Bearer::new(session_id.to_string())));

        let res = send_test_request(req, app_ctx).await;

        assert_eq!(res.status(), 200);

        let res_model: MlModel = read_body_json_as(res).await;

        assert_eq!(model, res_model.into());
    }

    #[ge_context::test]
    async fn it_uploads_models_with_the_bands_first(app_ctx: PostgresContext<NoTls>) {
        let app_ctx = app_ctx.with_inference_environment(
            geoengine_operators::machine_learning::inference::InferenceEnvironment::new(
                geoengine_operators::util::test::test_inference_config(
                    &format!("http://{}", geoengine_inference_worker::test_worker()),
                    Some(geoengine_inference_worker::TEST_API_KEY),
                ),
            )
            .unwrap(),
        );
        let mut test_data = TestDataUploads::default(); // remember created folder and remove them on drop

        let session = app_ctx.create_anonymous_session().await.unwrap();
        let session_id = session.id();

        // input `[batch, 2, -1, -1]`, output `[batch, 1, -1, -1]`
        let body = vec![(
            "model.onnx",
            include_bytes!("../../../../test_data/ml/onnx/test_bands_first_difference.onnx"),
        )];
        let req = TestRequest::post()
            .uri("/upload")
            .append_header((header::AUTHORIZATION, Bearer::new(session_id.to_string())))
            .set_multipart(body);
        let res = send_test_request(req, app_ctx.clone()).await;
        assert_eq!(res.status(), 200);
        let upload: IdResponse<UploadId> = read_body_json_as(res).await;
        test_data.uploads.push(upload.id);

        let model = |name: &str, input_dim_order| crate::machine_learning::MlModel {
            name: MlModelName::try_new(Some(session.user.id.to_string()), name).unwrap(),
            display_name: "Bands First".to_string(),
            description: "Band 0 minus band 1".to_string(),
            upload: upload.id,
            file_name: "model.onnx".to_string(),
            metadata: MlModelMetadata {
                input_type: RasterDataType::F32,
                output_type: RasterDataType::F32,
                // the tile size, since the model's height and width are dynamic
                input_shape: MlTensorShape3D::new_y_x_bands(512, 512, 2),
                output_shape: MlTensorShape3D::new_y_x_bands(512, 512, 1),
                input_no_data_handling: MlModelInputNoDataHandling::SkipIfNoData,
                output_no_data_handling: MlModelOutputNoDataHandling::NanIsNoData,
                output_measurement: Default::default(),
                input_dim_order,
            },
        };
        let add = |model: crate::machine_learning::MlModel| {
            let api_model: MlModel = model.into();
            TestRequest::post()
                .uri("/ml/models")
                .append_header((header::AUTHORIZATION, Bearer::new(session_id.to_string())))
                .set_json(&api_model)
        };

        let res = send_test_request(
            add(model("bands_last", MlModelInputDimOrder::BandsLast)),
            app_ctx.clone(),
        )
        .await;
        assert_eq!(res.status(), 400);
        let error: serde_json::Value = read_body_json_as(res).await;
        assert!(
            error["message"]
                .as_str()
                .unwrap()
                .contains("do not fit the metadata input shape"),
            "{error}"
        );

        let bands_first = model("bands_first", MlModelInputDimOrder::BandsFirst);
        let res = send_test_request(add(bands_first.clone()), app_ctx.clone()).await;
        assert_eq!(res.status(), 200);

        let req = TestRequest::get()
            .uri(&format!(
                "/ml/models/{}",
                MlModel::from(bands_first.clone()).name
            ))
            .append_header((header::AUTHORIZATION, Bearer::new(session_id.to_string())));
        let res = send_test_request(req, app_ctx).await;
        assert_eq!(res.status(), 200);
        let res_model: MlModel = read_body_json_as(res).await;
        assert_eq!(bands_first, res_model.into());
    }
}
