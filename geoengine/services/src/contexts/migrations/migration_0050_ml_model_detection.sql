CREATE TYPE "DetectionCoordinates" AS ENUM (
    'Pixels',
    'Normalized'
);

CREATE TYPE "DetectionColumn" AS ENUM (
    'X1',
    'Y1',
    'X2',
    'Y2',
    'Cx',
    'Cy',
    'W',
    'H',
    'Score',
    'Class',
    'Ignore'
);

CREATE TYPE "DetectionOutput" AS (
    name text,
    columns "DetectionColumn" []
);

CREATE TYPE "MlModelDetectionDecoder" AS ENUM (
    'Yolo',
    'Boxes'
);

CREATE TYPE "MlModelDetection" AS (
    decoder "MlModelDetectionDecoder",
    coordinates "DetectionCoordinates",
    objectness boolean,
    angle boolean,
    outputs "DetectionOutput" [],
    count text
);

-- existing models are raster models, they get NULL
ALTER TYPE "MlModelMetadata"
ADD ATTRIBUTE detection "MlModelDetection";
