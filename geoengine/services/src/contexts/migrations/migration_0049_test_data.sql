INSERT INTO uploads (id, files) VALUES
    ('00000000-0000-0000-0000-000000000001', '{}');

-- one model with metadata and one without
INSERT INTO ml_models (id, name, display_name, description, upload, metadata)
VALUES
    (
        '00000000-0000-0000-0000-000000000011',
        ROW(NULL, 'model')::"MlModelName",
        'model',
        'model',
        '00000000-0000-0000-0000-000000000001',
        ROW(
            'F32',
            'F32',
            ROW(1, 1, 2)::"MlTensorShape3D",
            ROW(1, 1, 1)::"MlTensorShape3D",
            ROW('SkipIfNoData', NULL)::"MlModelInputNoDataHandling",
            ROW('NanIsNoData', NULL)::"MlModelOutputNoDataHandling",
            ROW(NULL, NULL)::"Measurement",
            'BandsLast'
        )::"MlModelMetadata"
    ),
    (
        '00000000-0000-0000-0000-000000000012',
        ROW(NULL, 'no_metadata')::"MlModelName",
        'no metadata',
        'no metadata',
        '00000000-0000-0000-0000-000000000001',
        NULL
    );
