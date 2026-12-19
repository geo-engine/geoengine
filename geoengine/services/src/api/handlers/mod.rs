use crate::contexts::SessionId;
use crate::error::{Error, Result};
use std::str::FromStr;

pub mod cache;
pub mod datasets;
pub mod ebv;
pub mod layers;
pub mod machine_learning;
pub mod ogc;
pub mod permissions;
pub mod plots;
pub mod processing_graphs;
pub mod projects;
pub mod spatial_references;
pub mod tasks;
pub mod upload;
pub mod users;
pub mod wcs;
pub mod wfs;
pub mod wms;

/// The session id from the `Authorization: Bearer <session id>` header.
/// The header value has the scheme `Bearer`, one space and a non-empty token.
pub fn get_token(headers: &axum::http::HeaderMap) -> Result<SessionId> {
    let authorization =
        headers
            .get(axum::http::header::AUTHORIZATION)
            .ok_or(Error::Unauthorized {
                source: Box::new(Error::MissingAuthorizationHeader),
            })?;

    let token = std::str::from_utf8(authorization.as_bytes())
        .ok()
        .and_then(|value| value.split_once(' '))
        .filter(|(scheme, token)| *scheme == "Bearer" && !token.is_empty())
        .map(|(_, token)| token.trim())
        .ok_or(Error::Unauthorized {
            source: Box::new(Error::InvalidAuthorizationScheme),
        })?;

    SessionId::from_str(token).map_err(|_err| Error::Unauthorized {
        source: Box::new(Error::InvalidUuid),
    })
}
