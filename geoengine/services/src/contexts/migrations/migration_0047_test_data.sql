INSERT INTO uploads (id, files) VALUES
    ('00000000-0000-0000-0000-0000000000b1', '{}');

INSERT INTO ml_models (
    id, name, display_name, description, upload, metadata, file_name
) VALUES (
    '00000000-0000-0000-0000-0000000000c1',
    (NULL, 'classifier'),
    'Classifier',
    'A model from before the output measurement',
    '00000000-0000-0000-0000-0000000000b1',
    (
        'F32',
        'I64',
        (1, 1, 2),
        (1, 1, 1),
        ('SkipIfNoData', NULL),
        ('NanIsNoData', NULL)
    ),
    'model.onnx'
);
