use uuid::Uuid;

/// A role is identified by its issuer and name. The IDs in cached provenance
/// are `UUIDv5` hashes of the corresponding canonical resource and role tuples.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct CacheDependency {
    pub resource: Uuid,
    pub requirement: CacheRequirement,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum CacheRequirement {
    Unknown,
    Unrestricted,
    Role(Uuid),
}

/// The resource policies that contributed to one cached result.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub struct CacheProvenance {
    dependencies: [Option<CacheDependency>; 4],
    incomplete: bool,
}

impl CacheProvenance {
    pub const fn unknown() -> Self {
        Self {
            dependencies: [None; 4],
            incomplete: true,
        }
    }

    pub fn dependencies(&self) -> impl Iterator<Item = &CacheDependency> {
        self.dependencies.iter().flatten()
    }

    pub fn is_incomplete(&self) -> bool {
        self.incomplete
            || self
                .dependencies()
                .any(|entry| entry.requirement == CacheRequirement::Unknown)
    }

    pub fn requires_revalidation(&self) -> bool {
        self.incomplete
            || self
                .dependencies()
                .any(|entry| entry.requirement != CacheRequirement::Unrestricted)
    }

    pub fn add(&mut self, dependency: CacheDependency) {
        if self.dependencies().any(|known| *known == dependency) {
            return;
        }
        if let Some(slot) = self.dependencies.iter_mut().find(|entry| entry.is_none()) {
            *slot = Some(dependency);
        } else {
            self.incomplete = true;
        }
    }

    pub fn merge(&mut self, other: &Self) {
        self.incomplete |= other.incomplete;
        for dependency in other.dependencies() {
            self.add(*dependency);
        }
    }
}
