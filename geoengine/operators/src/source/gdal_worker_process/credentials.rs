use super::{GdalDatasetParameters, GdalProcessPoolError};
use async_trait::async_trait;
use serde::{Deserialize, Serialize};
use std::fmt;
use uuid::Uuid;

/// Resolves credentials for a physical read after Geo Engine cache lookups.
#[async_trait]
pub trait GdalReadAccess: Send + Sync + fmt::Debug {
    /// Distinguishes completed file content across provider configurations.
    fn content_namespace(&self) -> Uuid;
    /// Keeps in-flight failures within the credential context that caused them.
    fn read_scope(&self) -> Uuid;
    /// Identifies the file policy and its source collection.
    fn file_provenance(
        &self,
        params: &GdalDatasetParameters,
    ) -> geoengine_datatypes::primitives::CacheProvenance;
    /// Evaluates resource requirements before releasing data from a cache.
    fn cache_decision(
        &self,
        provenance: &geoengine_datatypes::primitives::CacheProvenance,
    ) -> crate::cache::access::CacheAccessDecision;

    /// Validates the requested physical read.
    fn check_file(&self, params: &GdalDatasetParameters) -> Result<(), GdalProcessPoolError>;
    /// Resolves credentials at dispatch, optionally replacing an expired grant.
    async fn credentials(
        &self,
        params: &GdalDatasetParameters,
        expired_generation: Option<Uuid>,
    ) -> Result<Option<S3ReadCredentials>, GdalProcessPoolError>;
}

/// Short-lived IPC credentials for one S3 read.
#[derive(Clone, Serialize, Deserialize)]
pub struct S3ReadCredentials {
    pub endpoint: String,
    pub access_key: String,
    pub secret_key: String,
    pub session_token: Option<String>,
    pub expiration: Option<chrono::DateTime<chrono::Utc>>,
    pub generation: Uuid,
}

impl fmt::Debug for S3ReadCredentials {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("S3ReadCredentials")
            .finish_non_exhaustive()
    }
}
