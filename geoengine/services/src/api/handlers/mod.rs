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
pub fn get_token(headers: &axum::http::HeaderMap) -> Result<SessionId> {
    session_id_from_authorization(
        headers
            .get(axum::http::header::AUTHORIZATION)
            .map(axum::http::HeaderValue::as_bytes),
    )
}

/// The session id from the value of an `Authorization` header: scheme `Bearer`, one space and a
/// non-empty token.
pub(crate) fn session_id_from_authorization(authorization: Option<&[u8]>) -> Result<SessionId> {
    let authorization = authorization.ok_or(Error::Unauthorized {
        source: Box::new(Error::MissingAuthorizationHeader),
    })?;

    let token = std::str::from_utf8(authorization)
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
