use super::{
    Result, WildliveError, WildliveLayerId,
    datasets::{CaptureFeature, ProjectFeature, StationFeature},
    error as wildlive_error,
    request_auth::WildliveAuthScope,
};
use crate::util::postgres::{DbResult, deferred_write_transaction};
use async_trait::async_trait;
use bb8_postgres::{PostgresConnectionManager, bb8::PooledConnection};
use chrono::{NaiveDate, Utc};
use geoengine_datatypes::dataset::DataProviderId;
use geoengine_macros::db_action;
use tokio_postgres::{
    Socket, Transaction,
    tls::{MakeTlsConnect, TlsConnect},
};
use wkt::to_wkt::ToWkt;

pub trait DatasetInDb {
    /// Table name of the dataset.
    fn table_name(&self) -> &str;
}

impl DatasetInDb for WildliveLayerId {
    fn table_name(&self) -> &str {
        match self {
            WildliveLayerId::Projects | WildliveLayerId::ProjectBounds => "wildlive_projects",
            WildliveLayerId::Stations { project_id: _ } => "wildlive_stations",
            WildliveLayerId::Captures { project_id: _ } => "wildlive_captures",
        }
    }
}

#[async_trait]
/// Cache storage for the [`WildliveDataConnector`] provider
/// Caches datasets for the current day, separately for each [`WildliveAuthScope`].
pub trait WildliveDbCache: Send + Sync {
    async fn has_projects(
        &self,
        provider_id: DataProviderId,
        scope: &WildliveAuthScope,
    ) -> Result<bool>;

    async fn insert_projects(
        &self,
        provider_id: DataProviderId,
        scope: &WildliveAuthScope,
        projects: &[ProjectFeature],
    ) -> Result<()>;

    async fn has_stations(
        &self,
        provider_id: DataProviderId,
        scope: &WildliveAuthScope,
        project_id: &str,
    ) -> Result<bool>;

    async fn insert_stations(
        &self,
        provider_id: DataProviderId,
        scope: &WildliveAuthScope,
        project_id: &str,
        stations: &[StationFeature],
    ) -> Result<()>;

    async fn has_captures(
        &self,
        provider_id: DataProviderId,
        scope: &WildliveAuthScope,
        project_id: &str,
    ) -> Result<bool>;

    async fn insert_captures(
        &self,
        provider_id: DataProviderId,
        scope: &WildliveAuthScope,
        project_id: &str,
        captures: &[CaptureFeature],
    ) -> Result<()>;

    async fn project_name_by_id(
        &self,
        provider_id: DataProviderId,
        scope: &WildliveAuthScope,
        project_id: &str,
    ) -> Result<Option<String>>;
}

#[async_trait]
impl<Tls> WildliveDbCache for crate::contexts::PostgresDb<Tls>
where
    Tls: MakeTlsConnect<Socket> + Clone + Send + Sync + 'static + std::fmt::Debug,
    <Tls as MakeTlsConnect<Socket>>::Stream: Send + Sync,
    <Tls as MakeTlsConnect<Socket>>::TlsConnect: Send,
    <<Tls as MakeTlsConnect<Socket>>::TlsConnect as TlsConnect<Socket>>::Future: Send,
{
    #[db_action(wildlive_error::CheckCachedProjects)]
    async fn has_projects(
        &self,
        provider_id: DataProviderId,
        scope: &WildliveAuthScope,
    ) -> Result<bool> {
        let current_date = Utc::now().date_naive();

        has_projects(
            self.conn_pool.get().await?,
            provider_id,
            scope,
            &current_date,
        )
        .await
    }

    #[db_action(wildlive_error::CacheProjects)]
    async fn insert_projects(
        &self,
        provider_id: DataProviderId,
        scope: &WildliveAuthScope,
        projects: &[ProjectFeature],
    ) -> Result<()> {
        let current_date = Utc::now().date_naive();

        let mut connection = self.conn_pool.get().await?;
        let transaction = deferred_write_transaction(&mut connection).await?;

        delete_old_cached_projects(&transaction, provider_id, scope, &current_date).await?;

        insert_projects(&transaction, provider_id, scope, &current_date, projects).await?;

        transaction.commit().await?;

        Ok(())
    }

    #[db_action(with = || wildlive_error::CheckCachedStations { project: project_id.to_string() })]
    async fn has_stations(
        &self,
        provider_id: DataProviderId,
        scope: &WildliveAuthScope,
        project_id: &str,
    ) -> Result<bool> {
        let current_date = Utc::now().date_naive();

        has_stations(
            self.conn_pool.get().await?,
            provider_id,
            scope,
            &current_date,
            project_id,
        )
        .await
    }

    #[db_action(with = || wildlive_error::CacheStations { project: project_id.to_string() })]
    async fn insert_stations(
        &self,
        provider_id: DataProviderId,
        scope: &WildliveAuthScope,
        project_id: &str,
        stations: &[StationFeature],
    ) -> Result<()> {
        let current_date = Utc::now().date_naive();

        let mut connection = self.conn_pool.get().await?;
        let transaction = deferred_write_transaction(&mut connection).await?;

        delete_old_cached_stations(&transaction, provider_id, scope, &current_date, project_id)
            .await?;

        insert_stations(
            &transaction,
            provider_id,
            scope,
            &current_date,
            project_id,
            stations,
        )
        .await?;

        transaction.commit().await?;

        Ok(())
    }

    #[db_action(with = || wildlive_error::CheckCachedCaptures { project: project_id.to_string() })]
    async fn has_captures(
        &self,
        provider_id: DataProviderId,
        scope: &WildliveAuthScope,
        project_id: &str,
    ) -> Result<bool> {
        let current_date = Utc::now().date_naive();

        has_captures(
            self.conn_pool.get().await?,
            provider_id,
            scope,
            &current_date,
            project_id,
        )
        .await
    }

    #[db_action(with = || wildlive_error::CacheCaptures { project: project_id.to_string() })]
    async fn insert_captures(
        &self,
        provider_id: DataProviderId,
        scope: &WildliveAuthScope,
        project_id: &str,
        captures: &[CaptureFeature],
    ) -> Result<()> {
        let current_date = Utc::now().date_naive();

        let mut connection = self.conn_pool.get().await?;
        let transaction = deferred_write_transaction(&mut connection).await?;

        delete_old_cached_captures(&transaction, provider_id, scope, &current_date, project_id)
            .await?;

        insert_captures(
            &transaction,
            provider_id,
            scope,
            &current_date,
            project_id,
            captures,
        )
        .await?;

        transaction.commit().await?;

        Ok(())
    }

    #[db_action(with = || wildlive_error::LoadProjectName { project: project_id.to_string() })]
    async fn project_name_by_id(
        &self,
        provider_id: DataProviderId,
        scope: &WildliveAuthScope,
        project_id: &str,
    ) -> Result<Option<String>> {
        let connection = self.conn_pool.get().await?;

        let row = connection
            .query_opt(
                "
                SELECT name
                FROM wildlive_projects
                WHERE
                    provider_id = $1 AND
                    auth_scope = $2 AND
                    project_id = $3
                ORDER BY cache_date DESC
                LIMIT 1
                ",
                &[&provider_id, &scope.as_str(), &project_id],
            )
            .await?;

        Ok(row.map(|r| r.get::<_, String>(0)))
    }
}

/// Deletes the projects cached on other days, and those of today in the given scope, which are
/// about to be replaced.
pub(crate) async fn delete_old_cached_projects(
    transaction: &Transaction<'_>,
    provider_id: DataProviderId,
    scope: &WildliveAuthScope,
    current_date: &NaiveDate,
) -> DbResult<(), WildliveError> {
    transaction
        .execute(
            "
            DELETE FROM wildlive_projects
            WHERE
                provider_id = $1 AND
                (cache_date <> $2 OR auth_scope = $3)
            ;
        ",
            &[&provider_id, &current_date, &scope.as_str()],
        )
        .await?;

    Ok(())
}

/// Deletes the stations cached on other days, and those of today of the project in the given
/// scope, which are about to be replaced.
pub(crate) async fn delete_old_cached_stations(
    transaction: &Transaction<'_>,
    provider_id: DataProviderId,
    scope: &WildliveAuthScope,
    current_date: &NaiveDate,
    project_id: &str,
) -> DbResult<(), WildliveError> {
    transaction
        .execute(
            "
            DELETE FROM wildlive_stations
            WHERE
                provider_id = $1 AND
                (cache_date <> $2 OR (auth_scope = $3 AND project_id = $4))
            ;
        ",
            &[&provider_id, &current_date, &scope.as_str(), &project_id],
        )
        .await?;

    Ok(())
}

/// Deletes the captures cached on other days, and those of today of the project in the given
/// scope, which are about to be replaced.
pub(crate) async fn delete_old_cached_captures(
    transaction: &Transaction<'_>,
    provider_id: DataProviderId,
    scope: &WildliveAuthScope,
    current_date: &NaiveDate,
    project_id: &str,
) -> DbResult<(), WildliveError> {
    transaction
        .execute(
            "
            DELETE FROM wildlive_captures
            WHERE
                provider_id = $1 AND
                (cache_date <> $2 OR (auth_scope = $3 AND project_id = $4))
            ;
        ",
            &[&provider_id, &current_date, &scope.as_str(), &project_id],
        )
        .await?;

    Ok(())
}

pub(crate) async fn has_projects<Tls>(
    connection: PooledConnection<'_, PostgresConnectionManager<Tls>>,
    provider_id: DataProviderId,
    scope: &WildliveAuthScope,
    current_date: &NaiveDate,
) -> DbResult<bool, WildliveError>
where
    Tls: MakeTlsConnect<Socket> + Clone + Send + Sync + 'static + std::fmt::Debug,
    <Tls as MakeTlsConnect<Socket>>::Stream: Send + Sync,
    <Tls as MakeTlsConnect<Socket>>::TlsConnect: Send,
    <<Tls as MakeTlsConnect<Socket>>::TlsConnect as TlsConnect<Socket>>::Future: Send,
{
    let exists = connection
        .query_one(
            "
                SELECT EXISTS (
                    SELECT 1
                    FROM wildlive_projects
                    WHERE
                        provider_id = $1 AND
                        cache_date = $2 AND
                        auth_scope = $3
                )
                ",
            &[&provider_id, &current_date, &scope.as_str()],
        )
        .await?
        .get::<_, bool>(0);

    Ok(exists)
}

pub(crate) async fn has_stations<Tls>(
    connection: PooledConnection<'_, PostgresConnectionManager<Tls>>,
    provider_id: DataProviderId,
    scope: &WildliveAuthScope,
    current_date: &NaiveDate,
    project_id: &str,
) -> DbResult<bool, WildliveError>
where
    Tls: MakeTlsConnect<Socket> + Clone + Send + Sync + 'static + std::fmt::Debug,
    <Tls as MakeTlsConnect<Socket>>::Stream: Send + Sync,
    <Tls as MakeTlsConnect<Socket>>::TlsConnect: Send,
    <<Tls as MakeTlsConnect<Socket>>::TlsConnect as TlsConnect<Socket>>::Future: Send,
{
    let exists = connection
        .query_one(
            "
                SELECT EXISTS (
                    SELECT 1
                    FROM wildlive_stations
                    WHERE
                        provider_id = $1 AND
                        cache_date = $2 AND
                        project_id = $3 AND
                        auth_scope = $4
                )
                ",
            &[&provider_id, &current_date, &project_id, &scope.as_str()],
        )
        .await?
        .get::<_, bool>(0);

    Ok(exists)
}

pub(crate) async fn has_captures<Tls>(
    connection: PooledConnection<'_, PostgresConnectionManager<Tls>>,
    provider_id: DataProviderId,
    scope: &WildliveAuthScope,
    current_date: &NaiveDate,
    project_id: &str,
) -> DbResult<bool, WildliveError>
where
    Tls: MakeTlsConnect<Socket> + Clone + Send + Sync + 'static + std::fmt::Debug,
    <Tls as MakeTlsConnect<Socket>>::Stream: Send + Sync,
    <Tls as MakeTlsConnect<Socket>>::TlsConnect: Send,
    <<Tls as MakeTlsConnect<Socket>>::TlsConnect as TlsConnect<Socket>>::Future: Send,
{
    let exists = connection
        .query_one(
            "
                SELECT EXISTS (
                    SELECT 1
                    FROM wildlive_captures
                    WHERE
                        provider_id = $1 AND
                        cache_date = $2 AND
                        project_id = $3 AND
                        auth_scope = $4
                )
                ",
            &[&provider_id, &current_date, &project_id, &scope.as_str()],
        )
        .await?
        .get::<_, bool>(0);

    Ok(exists)
}

pub(crate) async fn insert_projects(
    transaction: &Transaction<'_>,
    provider_id: DataProviderId,
    scope: &WildliveAuthScope,
    current_date: &NaiveDate,
    projects: &[ProjectFeature],
) -> DbResult<(), WildliveError> {
    let insert_statement = transaction
        .prepare_typed(
            "INSERT INTO
                wildlive_projects (
                    provider_id,
                    cache_date,
                    project_id,
                    name,
                    description,
                    geom,
                    auth_scope
                ) VALUES (
                    $1,
                    $2,
                    $3,
                    $4,
                    $5,
                    public.ST_GeomFromText($6),
                    $7
                );",
            &[
                tokio_postgres::types::Type::UUID,
                tokio_postgres::types::Type::DATE,
                tokio_postgres::types::Type::TEXT,
                tokio_postgres::types::Type::TEXT,
                tokio_postgres::types::Type::TEXT,
                tokio_postgres::types::Type::TEXT, // geometry
                tokio_postgres::types::Type::TEXT, // auth scope
            ],
        )
        .await?;

    for feature in projects {
        transaction
            .execute(
                &insert_statement,
                &[
                    &provider_id,
                    &current_date,
                    &feature.id,
                    &feature.name,
                    &feature.description,
                    &feature.geom.to_wkt().to_string(),
                    &scope.as_str(),
                ],
            )
            .await?;
    }

    Ok(())
}

pub(crate) async fn insert_stations(
    transaction: &Transaction<'_>,
    provider_id: DataProviderId,
    scope: &WildliveAuthScope,
    current_date: &NaiveDate,
    project_id: &str,
    stations: &[StationFeature],
) -> DbResult<(), WildliveError> {
    let insert_statement = transaction
        .prepare_typed(
            "INSERT INTO
                wildlive_stations (
                    provider_id,
                    cache_date,
                    project_id,
                    station_id,
                    name,
                    description,
                    location,
                    geom,
                    auth_scope
                ) VALUES (
                    $1,
                    $2,
                    $3,
                    $4,
                    $5,
                    $6,
                    $7,
                    public.ST_GeomFromText($8),
                    $9
                );",
            &[
                tokio_postgres::types::Type::UUID,
                tokio_postgres::types::Type::DATE,
                tokio_postgres::types::Type::TEXT,
                tokio_postgres::types::Type::TEXT,
                tokio_postgres::types::Type::TEXT,
                tokio_postgres::types::Type::TEXT,
                tokio_postgres::types::Type::TEXT,
                tokio_postgres::types::Type::TEXT, // geometry
                tokio_postgres::types::Type::TEXT, // auth scope
            ],
        )
        .await?;

    for feature in stations {
        transaction
            .execute(
                &insert_statement,
                &[
                    &provider_id,
                    &current_date,
                    &project_id,
                    &feature.id,
                    &feature.name,
                    &feature.description,
                    &feature.location,
                    &feature.geom.to_wkt().to_string(),
                    &scope.as_str(),
                ],
            )
            .await?;
    }

    Ok(())
}

pub(crate) async fn insert_captures(
    transaction: &Transaction<'_>,
    provider_id: DataProviderId,
    scope: &WildliveAuthScope,
    current_date: &NaiveDate,
    project_id: &str,
    captures: &[CaptureFeature],
) -> DbResult<(), WildliveError> {
    let insert_statement = transaction
        .prepare_typed(
            "INSERT INTO
                wildlive_captures (
                    provider_id,
                    cache_date,
                    image_object_id,
                    project_id,
                    station_setup_id,
                    capture_time_stamp,
                    accepted_name_usage_id,
                    vernacular_name,
                    scientific_name,
                    content_url,
                    geom,
                    auth_scope
                ) VALUES (
                    $1,
                    $2,
                    $3,
                    $4,
                    $5,
                    $6,
                    $7,
                    $8,
                    $9,
                    $10,
                    public.ST_GeomFromText($11),
                    $12
                );",
            &[
                tokio_postgres::types::Type::UUID,
                tokio_postgres::types::Type::DATE,
                tokio_postgres::types::Type::TEXT,
                tokio_postgres::types::Type::TEXT,
                tokio_postgres::types::Type::TEXT,
                tokio_postgres::types::Type::TIMESTAMPTZ,
                tokio_postgres::types::Type::TEXT,
                tokio_postgres::types::Type::TEXT,
                tokio_postgres::types::Type::TEXT,
                tokio_postgres::types::Type::TEXT,
                tokio_postgres::types::Type::TEXT, // geometry
                tokio_postgres::types::Type::TEXT, // auth scope
            ],
        )
        .await?;

    for feature in captures {
        transaction
            .execute(
                &insert_statement,
                &[
                    &provider_id,
                    &current_date,
                    &feature.id,
                    &project_id,
                    &feature.station_setup_id,
                    &feature.capture_time_stamp,
                    &feature.accepted_name_usage_id,
                    &feature.vernacular_name,
                    &feature.scientific_name,
                    &feature.content_url,
                    &feature.geom.to_wkt().to_string(),
                    &scope.as_str(),
                ],
            )
            .await?;
    }

    Ok(())
}
