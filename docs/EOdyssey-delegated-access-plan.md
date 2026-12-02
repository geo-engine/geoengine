# EOdyssey discussion: per-user STAC and S3 access

Today, bootstrap2 configures each STAC provider with credentials that Geo Engine uses for everyone. The proposal is to keep that behavior for anonymous sessions and use the signed-in CloudFerro user's quota whenever Geo Engine makes an upstream request on their behalf. Two decisions are open for team discussion.

## Should STAC and S3 delegation ship in one pull request or two?

**One PR** lets us review a complete tile request, from catalogue search to raster read, and see which account pays at each step. Identity and caching decisions can be reviewed once. The trade-off is a larger change whose rollout depends on both services accepting the EOdyssey login.

**Two PRs** let us verify STAC token acceptance and TED credential issuance independently. The first PR could establish how a request carries the user's identity and apply it to one service. The second could reuse that work for the other. The release question is whether mixed attribution is acceptable while only one path is enabled. If both must switch together, two PRs can still have a coordinated rollout.

## Should anonymous and signed-in users share cached results?

Consider an anonymous request that loads a tile, followed by a signed-in request for the same tile. A shared cache could serve the second request immediately. Only the first request consumes upstream quota. In the reverse order, a signed-in user could populate a result that an anonymous user later receives.

Sharing STAC results, raster blocks or rendered tiles saves repeat searches and reads **where callers are entitled to the same result**. Separate caches preserve differences in catalogue visibility and asset access, at the cost of more upstream requests and memory. A middle ground is to share results for collections with confirmed identical access and isolate the rest. Two signed-in users can also have different entitlements.

Which EOdyssey collections have equivalent catalogue **and** asset access across these groups? For those collections, is it acceptable that the account filling the cache bears the upstream cost? In every option, user credentials stay session-bound. The current STAC result cache holds file descriptions with GDAL options, so sharing those results would require keeping credentials out of them. [STAC cell cache](../geoengine/services/src/datasets/external/stac/cache.rs) · [STAC loading info](../geoengine/services/src/datasets/external/stac/loading_info.rs)

## Common ground

EOdyssey already signs users in through CloudFerro OIDC. The browser sends a Geo Engine session ID with tile requests. The single Geo Engine server stores the OIDC access and refresh tokens per session in PostgreSQL and can refresh the access token. Both services can use that session identity while the provider itself remains shared. [Session token store](../geoengine/services/src/users/postgres_userdb.rs) · [Provider lookup](../geoengine/services/src/layers/postgres_layer_db.rs)

### STAC authentication

Anonymous searches keep the provider's configured STAC access. A signed-in search would send the user's current OIDC access token to the trusted STAC service, including when fetching later pages. The question for staging is whether STAC accepts the EOdyssey token and attributes the search to that user. [STAC authentication and request coordination](../geoengine/services/src/datasets/external/stac/coordinator.rs)

### S3 authentication

Anonymous reads keep the provider's configured S3 key pair. For a signed-in read, the server would exchange the user's OIDC access token with CloudFerro TED for a temporary S3 key, secret and session token. Keeping that bundle in server memory until shortly before expiry lets concurrent tiles reuse it. GDAL needs the bundle as request options for both asset-header probes and raster reads. A new bundle can be issued on demand using the current OIDC token. [Asset probes](../geoengine/services/src/datasets/external/stac/asset_probe.rs) · [GDAL worker](../geoengine/operators/src/source/gdal_worker_process/process_impl.rs)
