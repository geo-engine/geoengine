# EOdyssey discussion: per-user STAC and S3 access

Today, bootstrap2 configures each STAC provider with credentials that Geo Engine uses for everyone. The proposal is to keep that behavior for anonymous sessions and use the signed-in CloudFerro user's quota whenever Geo Engine makes an upstream request on their behalf. The recommendations below are for team review.

## How should we split the work?

**We recommend two implementation PRs and one coordinated activation for EOdyssey.** Start with STAC because it exercises the shared question of whose session a provider request uses, with an access token Geo Engine already manages. The S3 PR can reuse that decision and focus its review on TED credential expiry and GDAL reads. Coordinating activation means a signed-in user's catalogue search and raster read start using their quota together.

| Option  | Benefit                                                                                                                                                 | Cost                                                                                                                                                                |
| ------- | ------------------------------------------------------------------------------------------------------------------------------------------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| One PR  | Reviewers can follow a tile from catalogue search to raster read and see how both services use the same identity.                                       | Token forwarding, credential exchange and GDAL worker behavior all need review at once. An unresolved TED or STAC integration question holds up the whole change.   |
| Two PRs | Each upstream contract can be verified independently. A problem with GDAL credential reuse can be investigated without changing how STAC authenticates. | The second PR depends on the first PR's session handling. Reviewing them separately still calls for a final end-to-end check of which account each service charges. |

## Who should share cached results?

**We recommend sharing results among anonymous requests to the same provider and isolating each signed-in session’s results initially.** Anonymous requests already use the same upstream identity. A CloudFerro login establishes who the caller is, but it does not establish that the caller can see the same catalogue items or read the same assets as another user. This matters for STAC searches, raster blocks and finished tiles. A warm tile can satisfy a request without either upstream service checking access.

| Option                                                          | Benefit                                                                                                     | Cost                                                                                                                                                                                     |
| --------------------------------------------------------------- | ----------------------------------------------------------------------------------------------------------- | ---------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| Share results across anonymous and signed-in callers            | Popular views load faster and consume less total upstream quota.                                            | The account filling the cache pays for the upstream request. A later caller could receive a result they lack permission to fetch, or an empty search cached by someone with less access. |
| Share within the anonymous group and isolate signed-in sessions | Each session can reuse its own work, and one caller's permissions cannot determine another's cached result. | Several users viewing the same scene can repeat the search and S3 read. Duplicate entries also compete for cache space.                                                                  |

Revisit sharing for a specific collection if repeated reads are a material cost, catalogue visibility and asset permissions are confirmed equivalent for the lifetime of the cached result, and the team accepts charging the account that filled it. A public catalogue alone does not establish that its rasters are public. In either design, OIDC tokens and TED credentials stay with their session. Today's STAC result cache can carry GDAL options in its file descriptions, so credentials would need to be removed from any result shared across identities. [STAC cell cache](../geoengine/services/src/datasets/external/stac/cache.rs) · [STAC loading info](../geoengine/services/src/datasets/external/stac/loading_info.rs)

## Common ground

EOdyssey already signs users in through CloudFerro OIDC. The browser sends a Geo Engine session ID with tile requests. The single Geo Engine server stores the OIDC access and refresh tokens per session in PostgreSQL and can refresh the access token. Both services can use that session identity while the provider itself remains shared. [Session token store](../geoengine/services/src/users/postgres_userdb.rs) · [Provider lookup](../geoengine/services/src/layers/postgres_layer_db.rs)

### STAC authentication

Anonymous searches keep the provider's configured STAC access. A signed-in search would send the user's current OIDC access token to the trusted STAC service, including when fetching later pages. The question for staging is whether STAC accepts the EOdyssey token and attributes the search to that user. [STAC authentication and request coordination](../geoengine/services/src/datasets/external/stac/coordinator.rs)

### S3 authentication

Anonymous reads keep the provider's configured S3 key pair. For a signed-in read, the server would exchange the user's OIDC access token with CloudFerro TED for a temporary S3 key, secret and session token. Keeping that bundle in server memory until shortly before expiry lets concurrent tiles reuse it. GDAL needs the bundle as request options for both asset-header probes and raster reads. A new bundle can be issued on demand using the current OIDC token. [Asset probes](../geoengine/services/src/datasets/external/stac/asset_probe.rs) · [GDAL worker](../geoengine/operators/src/source/gdal_worker_process/process_impl.rs)
