use geoengine_datatypes::primitives::{CacheProvenance, CacheRequirement};
use uuid::Uuid;

/// How a cache may answer this request after evaluating source policies.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CacheAccessDecision {
    Allow,
    Miss,
    Deny,
}

/// Evaluates the cached resources against the requesting identity.
pub trait CacheAccess: std::fmt::Debug + Send + Sync {
    fn evaluate(&self, provenance: &CacheProvenance) -> CacheAccessDecision;
}

/// The initial rollout shares completed content with all Geo Engine callers.
#[derive(Debug)]
pub struct PermissiveCacheAccess;

impl CacheAccess for PermissiveCacheAccess {
    fn evaluate(&self, _provenance: &CacheProvenance) -> CacheAccessDecision {
        CacheAccessDecision::Allow
    }
}

/// Evaluates known role requirements against a verified membership set.
#[derive(Debug)]
pub struct RoleCacheAccess<'a> {
    pub roles: &'a [Uuid],
}

impl CacheAccess for RoleCacheAccess<'_> {
    fn evaluate(&self, provenance: &CacheProvenance) -> CacheAccessDecision {
        if provenance.dependencies().any(|entry| {
            matches!(entry.requirement, CacheRequirement::Role(role) if !self.roles.contains(&role))
        }) {
            CacheAccessDecision::Deny
        } else if provenance.is_incomplete() {
            CacheAccessDecision::Miss
        } else {
            CacheAccessDecision::Allow
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use geoengine_datatypes::primitives::{CacheDependency, CacheHint};

    #[test]
    fn it_checks_all_dependencies_after_merging_cache_hints() {
        let collection = Uuid::from_u128(1);
        let first_file = Uuid::from_u128(2);
        let second_file = Uuid::from_u128(3);
        let provenance = |resource, role| {
            let mut provenance = CacheProvenance::default();
            provenance.add(CacheDependency {
                resource,
                requirement: CacheRequirement::Role(role),
            });
            CacheHint::max_duration().with_provenance(provenance)
        };
        let tile = provenance(Uuid::from_u128(11), collection)
            .merged(&provenance(Uuid::from_u128(12), first_file))
            .merged(&provenance(Uuid::from_u128(13), second_file));
        assert_eq!(
            RoleCacheAccess {
                roles: &[collection, first_file]
            }
            .evaluate(tile.provenance()),
            CacheAccessDecision::Deny
        );
        assert_eq!(
            RoleCacheAccess {
                roles: &[collection, first_file, second_file]
            }
            .evaluate(tile.provenance()),
            CacheAccessDecision::Allow
        );
        assert_eq!(
            RoleCacheAccess { roles: &[] }.evaluate(&CacheProvenance::unknown()),
            CacheAccessDecision::Miss
        );
        assert_eq!(
            RoleCacheAccess { roles: &[] }.evaluate(&CacheProvenance::default()),
            CacheAccessDecision::Allow
        );
        assert_eq!(
            PermissiveCacheAccess.evaluate(tile.provenance()),
            CacheAccessDecision::Allow
        );
    }
}
