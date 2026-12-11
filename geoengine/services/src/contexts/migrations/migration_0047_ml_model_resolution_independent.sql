ALTER TYPE "MlModelMetadata"
ADD ATTRIBUTE resolution_independent boolean;

-- existing models keep running on overview levels, as they did before
UPDATE ml_models
SET metadata.resolution_independent = TRUE
WHERE (metadata).input_type IS NOT NULL;
