ALTER TYPE "MlModelMetadata"
ADD ATTRIBUTE resolution_independent boolean;

-- existing models ran on overview levels, keep that
UPDATE ml_models
SET metadata.resolution_independent = TRUE
WHERE (metadata).input_type IS NOT NULL;
