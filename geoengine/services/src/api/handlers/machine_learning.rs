use crate::util::route_filter::RouteFilter;
use crate::util::server::routes;
use axum::extract::{FromRequestParts, State};
use geoengine_datatypes::machine_learning::MlModelName;
use geoengine_operators::{
    engine::ExecutionContext, machine_learning::model_checks::check_model_shape_limits,
};
use utoipa_axum::router::OpenApiRouter;

use crate::{
    api::model::{
        datatypes::MlModelName as ApiMlModelName, responses::ml_models::MlModelNameResponse,
        services::MlModel,
    },
    contexts::{ApplicationContext, SessionContext},
    machine_learning::{MlModelDb, MlModelListOptions, error::MachineLearningError},
    util::extractors::{Json, Path, Query},
    util::server::AppState,
};

pub(crate) fn init_ml_routes<C>(filter: &RouteFilter) -> OpenApiRouter<AppState<C>>
where
    C: ApplicationContext,
    C::Session: FromRequestParts<AppState<C>> + Send,
{
    routes!(
        OpenApiRouter::new(),
        filter,
        add_ml_model,
        list_ml_models,
        get_ml_model,
    )
}

crate::util::problem::problem_response_error!(MachineLearningError);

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
    // the other shape checks depend on the input's tiles, the `Onnx` operator does them
    check_model_shape_limits(
        &ml_model_metadata.metadata,
        exe_context.tiling_specification().max_tile_size_pixels,
    )?;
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
    use geoengine_datatypes::{
        machine_learning::MlTensorShape3D, primitives::Measurement, raster::RasterDataType,
    };
    use geoengine_operators::machine_learning::{
        DetectionColumn, DetectionCoordinates, DetectionOutput, MlModelDetection,
        MlModelInputDimOrder, MlModelInputNoDataHandling, MlModelMetadata,
        MlModelOutputNoDataHandling,
    };
    use tokio_postgres::NoTls;

    #[tokio::test]
    async fn it_answers_worker_faults_as_server_errors() {
        use crate::util::problem::status_of_kind;
        use geoengine_error::ClassifiedError;
        use geoengine_operators::machine_learning::MachineLearningError as Error;

        let status = |error: Error| status_of_kind(MachineLearningError::from(error).kind());
        let answer = |code: u16| Error::WorkerAnswer {
            status: reqwest::StatusCode::from_u16(code).unwrap(),
            message: String::new(),
        };

        assert_eq!(status(answer(503)), axum::http::StatusCode::BAD_GATEWAY);
        assert!(MachineLearningError::from(answer(503)).is_transient());
        assert_eq!(status(answer(500)), axum::http::StatusCode::BAD_GATEWAY);
        assert!(!MachineLearningError::from(answer(500)).is_transient());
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
                resolution_independent: false,
                detection: None,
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
                resolution_independent: false,
                detection: None,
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
            error["detail"]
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

    /// A detection model of an 8×8 window in the file `<file>.onnx` of `upload`.
    fn detection_model(
        name: MlModelName,
        upload: UploadId,
        file: &str,
        detection: MlModelDetection,
        output_measurement: Measurement,
    ) -> crate::machine_learning::MlModel {
        crate::machine_learning::MlModel {
            display_name: name.name.clone(),
            name,
            description: "Detections".to_string(),
            upload,
            file_name: format!("{file}.onnx"),
            metadata: MlModelMetadata {
                input_type: RasterDataType::F32,
                output_type: RasterDataType::U8,
                input_shape: MlTensorShape3D::new_y_x_bands(8, 8, 1),
                // not used for a detection model, neither as a tile size
                output_shape: MlTensorShape3D::new_y_x_bands(84, 8400, 1),
                input_no_data_handling: MlModelInputNoDataHandling::SkipIfNoData,
                output_no_data_handling: MlModelOutputNoDataHandling::NanIsNoData,
                output_measurement,
                input_dim_order: MlModelInputDimOrder::BandsLast,
                resolution_independent: false,
                detection: Some(detection),
            },
        }
    }

    /// Detections in the outputs `boxes`, with the given columns, and `scores`.
    fn detection_boxes(columns: &[DetectionColumn], count: Option<&str>) -> MlModelDetection {
        MlModelDetection::Boxes {
            coordinates: DetectionCoordinates::Normalized,
            outputs: vec![
                DetectionOutput {
                    name: "boxes".to_string(),
                    columns: columns.to_vec(),
                },
                DetectionOutput {
                    name: "scores".to_string(),
                    columns: vec![DetectionColumn::Score],
                },
            ],
            count: count.map(str::to_string),
        }
    }

    #[ge_context::test]
    async fn it_checks_detection_descriptions_at_upload(app_ctx: PostgresContext<NoTls>) {
        use DetectionColumn::{Cx, X1, X2, Y1, Y2};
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
        let authorization = (header::AUTHORIZATION, Bearer::new(session.id().to_string()));

        let body = [
            "test_detection_three_outputs.onnx",
            "test_detection_pixels.onnx",
        ]
        .map(|file| {
            let path = geoengine_datatypes::test_data!("ml/onnx").join(file);
            (file, std::fs::read(path).unwrap())
        });
        let req = TestRequest::post()
            .uri("/upload")
            .append_header(authorization.clone())
            .set_multipart(body.to_vec());
        let res = send_test_request(req, app_ctx.clone()).await;
        assert_eq!(res.status(), 200);
        let upload: IdResponse<UploadId> = read_body_json_as(res).await;
        test_data.uploads.push(upload.id);

        let yolo = MlModelDetection::Yolo {
            objectness: false,
            angle: false,
            coordinates: DetectionCoordinates::Pixels,
        };
        let classes = Measurement::classification(
            "objects".to_string(),
            [(0, "object".to_string()), (1, "other".to_string())].into(),
        );
        let corners = [X1, Y1, X2, Y2];
        let (boxes_file, yolo_file) = ("test_detection_three_outputs", "test_detection_pixels");
        // the file, the description, the measurement and a part of the error, if it is rejected
        let cases = [
            (
                boxes_file,
                detection_boxes(&corners, Some("labels")),
                Measurement::Unitless,
                None,
            ),
            (yolo_file, yolo.clone(), classes, None),
            (
                boxes_file,
                detection_boxes(&[X1, Y1, X2, Cx], None),
                Measurement::Unitless,
                Some("exactly once"),
            ),
            (
                boxes_file,
                detection_boxes(&corners, Some("num_detections")),
                Measurement::Unitless,
                Some("no output `num_detections`"),
            ),
            (
                yolo_file,
                yolo,
                Measurement::Unitless,
                Some("classification"),
            ),
        ];
        for (case, (file, detection, measurement, rejection)) in cases.into_iter().enumerate() {
            let name =
                MlModelName::try_new(Some(session.user.id.to_string()), format!("model_{case}"))
                    .unwrap();
            let model = detection_model(name, upload.id, file, detection, measurement);
            let api_model = MlModel::from(model.clone());
            let req = TestRequest::post()
                .uri("/ml/models")
                .append_header(authorization.clone())
                .set_json(&api_model);
            let res = send_test_request(req, app_ctx.clone()).await;
            if let Some(rejection) = rejection {
                assert_eq!(res.status(), 400, "case {case}");
                let error: serde_json::Value = read_body_json_as(res).await;
                let detail = error["detail"].as_str().unwrap();
                assert!(detail.contains(rejection), "case {case}: {error}");
                continue;
            }
            assert_eq!(res.status(), 200, "case {case}");

            let req = TestRequest::get()
                .uri(&format!("/ml/models/{}", api_model.name))
                .append_header(authorization.clone());
            let stored: MlModel =
                read_body_json_as(send_test_request(req, app_ctx.clone()).await).await;
            assert_eq!(model, stored.into(), "case {case}");
        }
    }
}
