CREATE TYPE "MlModelInputDimOrder" AS ENUM (
    'BandsLast',
    'BandsFirst'
);

ALTER TYPE "MlModelMetadata" ADD ATTRIBUTE output_measurement "Measurement";

ALTER TYPE "MlModelMetadata" ADD ATTRIBUTE
input_dim_order "MlModelInputDimOrder";

-- existing models keep what they had: a unitless output and the bands last
UPDATE ml_models
SET
    metadata.output_measurement = (NULL, NULL),
    metadata.input_dim_order = 'BandsLast'
WHERE (metadata).input_type IS NOT NULL;
