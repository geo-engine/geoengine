use super::{ProjCrsMetadataProvider, StaticCrsMetadataProvider};
use crate::spatial_reference::{CrsMetadata, CrsMetadataLookup, SpatialReference};
use crate::util::Result;

/// A [`CrsMetadataLookup`] that takes the metadata from the static registry
/// ([`StaticCrsMetadataProvider`]) and asks `P`, by default PROJ, only for spatial references
/// outside of it.
///
/// A server plugs in a `P` that caches what PROJ resolves.
#[derive(Debug, Clone)]
pub struct MixedCrsMetadataProvider<P = ProjCrsMetadataProvider> {
    fallback: P,
}

/// Asks PROJ on every call for spatial references outside the static registry
impl Default for MixedCrsMetadataProvider {
    fn default() -> Self {
        Self::new(ProjCrsMetadataProvider)
    }
}

impl<P: CrsMetadataLookup> MixedCrsMetadataProvider<P> {
    pub fn new(fallback: P) -> Self {
        Self { fallback }
    }
}

impl<P: CrsMetadataLookup> CrsMetadataLookup for MixedCrsMetadataProvider<P> {
    fn lookup(&self, spatial_reference: SpatialReference) -> Result<CrsMetadata> {
        if let Some(metadata) = StaticCrsMetadataProvider::find(spatial_reference) {
            tracing::trace!("Using StaticCrsMetadataProvider for {spatial_reference}");
            return Ok(metadata);
        }

        tracing::trace!("Using the fallback metadata provider for {spatial_reference}");
        self.fallback.lookup(spatial_reference)
    }
}
