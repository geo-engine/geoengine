use crate::api::handlers::datasets::{AddDatasetMdTile, AddDatasetTile};
use crate::api::model::datatypes::SpatialPartition2D;
use crate::api::model::services::{DataPath, UpdateDataset};
use crate::config::{DatasetService, get_config_element};
use crate::contexts::PostgresDb;
use crate::datasets::listing::Provenance;
use crate::datasets::listing::{DatasetListOptions, DatasetListing, DatasetProvider};
use crate::datasets::listing::{OrderBy, ProvenanceOutput};
use crate::datasets::storage::{Dataset, DatasetDb, DatasetStore, MetaDataDefinition};
use crate::datasets::upload::FileId;
use crate::datasets::upload::{Upload, UploadDb, UploadId};
use crate::datasets::{AddDataset, DatasetIdAndName, DatasetName};
use crate::error::{self, Error, Result};
use crate::identifier;
use crate::permissions::TxPermissionDb;
use crate::permissions::{Permission, RoleId};
use crate::projects::Symbology;
use crate::util::postgres::PostgresErrorExt;
use async_trait::async_trait;
use bb8_postgres::PostgresConnectionManager;
use bb8_postgres::bb8::PooledConnection;
use bb8_postgres::tokio_postgres::Socket;
use bb8_postgres::tokio_postgres::tls::{MakeTlsConnect, TlsConnect};
use futures::{StreamExt, TryStreamExt, future, stream, stream::BoxStream};
use geoengine_datatypes::dataset::{DataId, DatasetId};
use geoengine_datatypes::error::BoxedResultExt;
use geoengine_datatypes::primitives::{
    BandSelection, QueryRectangle, RasterQueryRectangle, TimeDimension, TimeInstance,
    TryIrregularTimeFillIterExt, TryRegularTimeFillIterExt,
};
use geoengine_datatypes::primitives::{TimeInterval, VectorQueryRectangle};
use geoengine_datatypes::raster::{GridBoundingBoxExt, SpatialGridDefinition};
use geoengine_datatypes::util::Identifier;
use geoengine_operators::engine::{FootprintDetail, TypedResultDescriptor};
use geoengine_operators::engine::{
    MetaData, MetaDataProvider, RasterResultDescriptor, VectorResultDescriptor,
};
use geoengine_operators::mock::MockDatasetDataSourceLoadingInfo;
use geoengine_operators::source::{
    GdalDatasetParameters, GdalLoadingInfo, GdalMdMetaData, MdDatasetFile, MdLoadingInfo,
    MdLoadingInfoQueryRectangle, MdPresentation, MdVariable, MultiBandGdalFootprints,
    MultiBandGdalLoadingInfo, MultiBandGdalLoadingInfoPart, MultiBandGdalLoadingInfoQueryRectangle,
    MultiBandGdalMetaData, MultiBandGdalMetaDataProvider, OgrSourceDataset, StepFootprint,
    TileFile,
};
use indoc::{formatdoc, indoc};
use postgres_types::{FromSql, ToSql};
use std::collections::HashSet;
use tokio_postgres::{GenericClient, Transaction};

#[async_trait]
pub trait PostgresStorable<Tls>: Send + Sync
where
    Tls: MakeTlsConnect<Socket> + Clone + Send + Sync + 'static,
    <Tls as MakeTlsConnect<Socket>>::Stream: Send + Sync,
    <Tls as MakeTlsConnect<Socket>>::TlsConnect: Send,
    <<Tls as MakeTlsConnect<Socket>>::TlsConnect as TlsConnect<Socket>>::Future: Send,
{
    fn to_typed_metadata(&self) -> Result<DatasetMetaData<'_>>;
}

pub struct DatasetMetaData<'m> {
    pub meta_data: &'m MetaDataDefinition,
    pub result_descriptor: TypedResultDescriptor,
}

fn try_get_dataset_by_key_operators<T>(
    row: &tokio_postgres::Row,
    index: &str,
    dataset_id: &DatasetId,
) -> geoengine_operators::util::Result<T>
where
    for<'a> T: postgres_types::FromSql<'a> + Send + Sync + 'static,
{
    row.try_get(index).map_err(|error| {
        tracing::error!(
            dataset_id = %dataset_id,
            column = ?index,
            error = %error,
            "Malformed dataset value in PostgreSQL row."
        );
        geoengine_operators::error::Error::MetaData {
            source: Box::new(error),
        }
    })
}

fn try_get_dataset_by_index_operators<T>(
    row: &tokio_postgres::Row,
    index: usize,
    dataset_id: &DatasetId,
) -> geoengine_operators::util::Result<T>
where
    for<'a> T: postgres_types::FromSql<'a> + Send + Sync + 'static,
{
    row.try_get(index).map_err(|error| {
        tracing::error!(
            dataset_id = %dataset_id,
            column = index,
            error = %error,
            "Malformed dataset value in PostgreSQL row."
        );
        geoengine_operators::error::Error::MetaData {
            source: Box::new(error),
        }
    })
}

fn try_get_dataset_by_index<T>(
    row: &tokio_postgres::Row,
    index: usize,
    dataset_id: &DatasetId,
) -> Result<T>
where
    for<'a> T: postgres_types::FromSql<'a> + Send + Sync + 'static,
{
    row.try_get(index).map_err(|error| {
        tracing::error!(
            dataset_id = %dataset_id,
            column = index,
            error = %error,
            "Malformed dataset value in PostgreSQL row."
        );
        error::Error::TokioPostgres { source: error }
    })
}

#[derive(Debug, Clone, ToSql, FromSql)]
pub struct FileUpload {
    pub id: FileId,
    pub name: String,
    pub byte_size: i64,
}

impl From<crate::datasets::upload::FileUpload> for FileUpload {
    fn from(upload: crate::datasets::upload::FileUpload) -> Self {
        Self {
            id: upload.id,
            name: upload.name,
            byte_size: upload.byte_size as i64,
        }
    }
}

impl From<&crate::datasets::upload::FileUpload> for FileUpload {
    fn from(upload: &crate::datasets::upload::FileUpload) -> Self {
        Self {
            id: upload.id,
            name: upload.name.clone(),
            byte_size: upload.byte_size as i64,
        }
    }
}

impl From<FileUpload> for crate::datasets::upload::FileUpload {
    fn from(upload: FileUpload) -> Self {
        Self {
            id: upload.id,
            name: upload.name,
            byte_size: upload.byte_size as u64,
        }
    }
}

impl<Tls> DatasetDb for PostgresDb<Tls>
where
    Tls: MakeTlsConnect<Socket> + Clone + Send + Sync + 'static + std::fmt::Debug,
    <Tls as MakeTlsConnect<Socket>>::Stream: Send + Sync,
    <Tls as MakeTlsConnect<Socket>>::TlsConnect: Send,
    <<Tls as MakeTlsConnect<Socket>>::TlsConnect as TlsConnect<Socket>>::Future: Send,
{
}

#[expect(clippy::too_many_lines, reason = "TODO: split the queries")]
#[async_trait]
impl<Tls> DatasetProvider for PostgresDb<Tls>
where
    Tls: MakeTlsConnect<Socket> + Clone + Send + Sync + 'static + std::fmt::Debug,
    <Tls as MakeTlsConnect<Socket>>::Stream: Send + Sync,
    <Tls as MakeTlsConnect<Socket>>::TlsConnect: Send,
    <<Tls as MakeTlsConnect<Socket>>::TlsConnect as TlsConnect<Socket>>::Future: Send,
{
    async fn list_datasets(&self, options: DatasetListOptions) -> Result<Vec<DatasetListing>> {
        let conn = self.conn_pool.get().await?;

        let mut pos = 3;
        let order_sql = if options.order == OrderBy::NameAsc {
            "display_name ASC"
        } else {
            "display_name DESC"
        };

        let filter_sql = if options.filter.is_some() {
            pos += 1;
            format!("AND display_name ILIKE ${pos} ESCAPE '\\'")
        } else {
            String::new()
        };

        let (filter_tags_sql, filter_tags_list) = if let Some(filter_tags) = &options.tags {
            pos += 1;
            (format!("AND d.tags @> ${pos}::text[]"), filter_tags.clone())
        } else {
            (String::new(), vec![])
        };

        let stmt = conn
            .prepare(&formatdoc! {"
                SELECT
                    d.id,
                    d.name,
                    d.display_name,
                    d.description,
                    d.tags,
                    d.source_operator,
                    d.result_descriptor,
                    d.symbology,
                    ((d.meta_data).gdal_md_meta_data).presentation
                FROM
                    user_permitted_datasets p JOIN datasets d
                        ON (p.dataset_id = d.id)
                WHERE
                    p.user_id = $1
                    {filter_sql}
                    {filter_tags_sql}
                ORDER BY {order_sql}
                LIMIT $2
                OFFSET $3;
            "})
            .await?;

        let rows = match (options.filter, options.tags) {
            (Some(filter), Some(_)) => {
                conn.query(
                    &stmt,
                    &[
                        &self.session.user.id,
                        &i64::from(options.limit),
                        &i64::from(options.offset),
                        &format!("%{}%", filter.replace('%', "\\%").replace('_', "\\_")),
                        &filter_tags_list,
                    ],
                )
                .await?
            }
            (Some(filter), None) => {
                conn.query(
                    &stmt,
                    &[
                        &self.session.user.id,
                        &i64::from(options.limit),
                        &i64::from(options.offset),
                        &format!("%{}%", filter.replace('%', "\\%").replace('_', "\\_")),
                    ],
                )
                .await?
            }
            (None, Some(_)) => {
                conn.query(
                    &stmt,
                    &[
                        &self.session.user.id,
                        &i64::from(options.limit),
                        &i64::from(options.offset),
                        &filter_tags_list,
                    ],
                )
                .await?
            }
            (None, None) => {
                conn.query(
                    &stmt,
                    &[
                        &self.session.user.id,
                        &i64::from(options.limit),
                        &i64::from(options.offset),
                    ],
                )
                .await?
            }
        };

        Ok(rows
            .iter()
            .map(|row| {
                // get the real TypedResultDescriptor and convert it to the API one
                let result_desc: TypedResultDescriptor =
                    presented_descriptor(row.get(6), row.get(8));
                let result_desc = result_desc.into();

                Result::<DatasetListing>::Ok(DatasetListing {
                    id: row.get(0),
                    name: row.get(1),
                    display_name: row.get(2),
                    description: row.get(3),
                    tags: row.get::<_, Option<Vec<String>>>(4).unwrap_or_default(),
                    source_operator: row.get(5),
                    result_descriptor: result_desc,
                    symbology: row.get(7),
                })
            })
            .filter_map(Result::ok)
            .collect())
    }

    async fn load_dataset(&self, dataset: &DatasetId) -> Result<Dataset> {
        let conn = self.conn_pool.get().await?;
        let stmt = conn
            .prepare(indoc! {"
                    SELECT
                        d.id,
                        d.name,
                        d.display_name,
                        d.description,
                        d.result_descriptor,
                        d.source_operator,
                        d.symbology,
                        d.provenance,
                        d.tags,
                        d.data_path,
                        ((d.meta_data).gdal_md_meta_data).presentation
                    FROM
                        user_permitted_datasets p JOIN datasets d
                            ON (p.dataset_id = d.id)
                    WHERE
                        p.user_id = $1 AND d.id = $2
                    LIMIT
                        1
                "})
            .await?;

        let row = conn
            .query_opt(&stmt, &[&self.session.user.id, dataset])
            .await?;

        let row = row.ok_or(error::Error::UnknownDatasetId)?;

        Ok(Dataset {
            id: row.get(0),
            name: row.get(1),
            display_name: row.get(2),
            description: row.get(3),
            result_descriptor: presented_descriptor(row.get(4), row.get(10)),
            source_operator: row.get(5),
            symbology: row.get(6),
            provenance: row.get(7),
            tags: row.get(8),
            data_path: row.get(9),
        })
    }

    async fn load_provenance(&self, dataset: &DatasetId) -> Result<ProvenanceOutput> {
        let conn = self.conn_pool.get().await?;

        let stmt = conn
            .prepare(
                "
            SELECT 
                d.provenance 
            FROM 
                user_permitted_datasets p JOIN datasets d
                    ON(p.dataset_id = d.id)
            WHERE 
                p.user_id = $1 AND d.id = $2
            LIMIT 
                1",
            )
            .await?;

        let row = conn
            .query_opt(&stmt, &[&self.session.user.id, dataset])
            .await?;

        let row = row.ok_or(error::Error::UnknownDatasetId)?;

        Ok(ProvenanceOutput {
            data: (*dataset).into(),
            provenance: row.get(0),
        })
    }

    async fn load_loading_info(&self, dataset: &DatasetId) -> Result<MetaDataDefinition> {
        let conn = self.conn_pool.get().await?;

        let stmt = conn
            .prepare(
                "
            SELECT 
                meta_data 
            FROM 
                user_permitted_datasets p JOIN datasets d
                    ON(p.dataset_id = d.id)
            WHERE 
                p.user_id = $1 AND d.id = $2
            LIMIT 
                1",
            )
            .await?;

        let row = conn
            .query_opt(&stmt, &[&self.session.user.id, dataset])
            .await?
            .ok_or(Error::UnknownDatasetId)?;

        try_get_dataset_by_index::<MetaDataDefinition>(&row, 0, dataset)
    }

    async fn resolve_dataset_name_to_id(
        &self,
        dataset_name: &DatasetName,
    ) -> Result<Option<DatasetId>> {
        let conn = self.conn_pool.get().await?;

        let stmt = conn
            .prepare(
                "
            SELECT
                d.id
            FROM
                user_permitted_datasets p JOIN datasets d
                    ON (p.dataset_id = d.id)
            WHERE
                d.name = $1::\"DatasetName\" AND p.user_id = $2
            LIMIT
                1",
            )
            .await?;

        let row = conn
            .query_opt(&stmt, &[&dataset_name, &self.session.user.id])
            .await?;

        Ok(row.map(|row| row.get(0)))
    }

    async fn dataset_autocomplete_search(
        &self,
        tags: Option<Vec<String>>,
        search_string: String,
        limit: u32,
        offset: u32,
    ) -> Result<Vec<String>> {
        let connection = self.conn_pool.get().await?;

        let limit = i64::from(limit);
        let offset = i64::from(offset);
        let search_string = format!(
            "%{}%",
            search_string.replace('%', "\\%").replace('_', "\\_")
        );

        let mut query_params: Vec<&(dyn ToSql + Sync)> =
            vec![&self.session.user.id, &limit, &offset, &search_string];

        let tags_clause = if let Some(tags) = &tags {
            query_params.push(tags);
            " AND tags @> $5::text[]".to_string()
        } else {
            String::new()
        };

        let stmt = connection
            .prepare(&format!(
                "
            SELECT 
                display_name
            FROM 
                user_permitted_datasets p JOIN datasets d ON (p.dataset_id = d.id)
            WHERE 
                p.user_id = $1
                AND display_name ILIKE $4 ESCAPE '\\'
                {tags_clause}
            ORDER BY display_name ASC
            LIMIT $2
            OFFSET $3;"
            ))
            .await?;

        let rows = connection.query(&stmt, &query_params).await?;

        Ok(rows.iter().map(|row| row.get(0)).collect())
    }
}

#[async_trait]
impl<Tls>
    MetaDataProvider<MockDatasetDataSourceLoadingInfo, VectorResultDescriptor, VectorQueryRectangle>
    for PostgresDb<Tls>
where
    Tls: MakeTlsConnect<Socket> + Clone + Send + Sync + 'static + std::fmt::Debug,
    <Tls as MakeTlsConnect<Socket>>::Stream: Send + Sync,
    <Tls as MakeTlsConnect<Socket>>::TlsConnect: Send,
    <<Tls as MakeTlsConnect<Socket>>::TlsConnect as TlsConnect<Socket>>::Future: Send,
{
    async fn meta_data(
        &self,
        _id: &DataId,
    ) -> geoengine_operators::util::Result<
        Box<
            dyn MetaData<
                    MockDatasetDataSourceLoadingInfo,
                    VectorResultDescriptor,
                    VectorQueryRectangle,
                >,
        >,
    > {
        Err(geoengine_operators::error::Error::NotYetImplemented)
    }
}

#[async_trait]
impl<Tls> MetaDataProvider<OgrSourceDataset, VectorResultDescriptor, VectorQueryRectangle>
    for PostgresDb<Tls>
where
    Tls: MakeTlsConnect<Socket> + Clone + Send + Sync + 'static + std::fmt::Debug,
    <Tls as MakeTlsConnect<Socket>>::Stream: Send + Sync,
    <Tls as MakeTlsConnect<Socket>>::TlsConnect: Send,
    <<Tls as MakeTlsConnect<Socket>>::TlsConnect as TlsConnect<Socket>>::Future: Send,
{
    async fn meta_data(
        &self,
        id: &DataId,
    ) -> geoengine_operators::util::Result<
        Box<dyn MetaData<OgrSourceDataset, VectorResultDescriptor, VectorQueryRectangle>>,
    > {
        let id = id
            .internal()
            .ok_or(geoengine_operators::error::Error::DataIdTypeMissMatch)?;

        let mut conn = self.conn_pool.get().await.map_err(|e| {
            geoengine_operators::error::Error::MetaData {
                source: Box::new(e),
            }
        })?;
        let tx = conn.build_transaction().start().await.map_err(|e| {
            geoengine_operators::error::Error::MetaData {
                source: Box::new(e),
            }
        })?;

        if !self
            .has_permission_in_tx(id, Permission::Read, &tx)
            .await
            .map_err(|e| geoengine_operators::error::Error::MetaData {
                source: geoengine_error::ClassifiedBox::boxed(e),
            })?
        {
            // answered like an unknown dataset, so that it does not reveal that it exists
            return Err(geoengine_operators::error::Error::UnknownDatasetId);
        }

        let stmt = tx
            .prepare(
                "
            SELECT
                d.meta_data
            FROM
                user_permitted_datasets p JOIN datasets d
                    ON (p.dataset_id = d.id)
            WHERE
                d.id = $1 AND p.user_id = $2
            LIMIT 
                1",
            )
            .await
            .map_err(|e| geoengine_operators::error::Error::MetaData {
                source: Box::new(e),
            })?;

        let row = tx
            .query_opt(&stmt, &[&id, &self.session.user.id])
            .await
            .map_err(|e| geoengine_operators::error::Error::MetaData {
                source: Box::new(e),
            })?
            .ok_or(geoengine_operators::error::Error::UnknownDatasetId)?;

        let meta_data: MetaDataDefinition =
            try_get_dataset_by_key_operators(&row, "meta_data", &id)?;

        let MetaDataDefinition::OgrMetaData(meta_data) = meta_data else {
            return Err(geoengine_operators::error::Error::MetaData {
                source: Box::new(geoengine_operators::error::Error::InvalidType {
                    expected: "OgrMetaData".to_string(),
                    found: meta_data.type_name().to_string(),
                }),
            });
        };

        tx.commit()
            .await
            .map_err(|e| geoengine_operators::error::Error::MetaData {
                source: Box::new(e),
            })?;

        Ok(Box::new(meta_data))
    }
}

#[async_trait]
impl<Tls> MetaDataProvider<GdalLoadingInfo, RasterResultDescriptor, RasterQueryRectangle>
    for PostgresDb<Tls>
where
    Tls: MakeTlsConnect<Socket> + Clone + Send + Sync + 'static + std::fmt::Debug,
    <Tls as MakeTlsConnect<Socket>>::Stream: Send + Sync,
    <Tls as MakeTlsConnect<Socket>>::TlsConnect: Send,
    <<Tls as MakeTlsConnect<Socket>>::TlsConnect as TlsConnect<Socket>>::Future: Send,
{
    async fn meta_data(
        &self,
        id: &DataId,
    ) -> geoengine_operators::util::Result<
        Box<dyn MetaData<GdalLoadingInfo, RasterResultDescriptor, RasterQueryRectangle>>,
    > {
        let id = id
            .internal()
            .ok_or(geoengine_operators::error::Error::DataIdTypeMissMatch)?;

        let mut conn = self.conn_pool.get().await.map_err(|e| {
            geoengine_operators::error::Error::MetaData {
                source: Box::new(e),
            }
        })?;
        let tx = conn.build_transaction().start().await.map_err(|e| {
            geoengine_operators::error::Error::MetaData {
                source: Box::new(e),
            }
        })?;

        if !self
            .has_permission_in_tx(id, Permission::Read, &tx)
            .await
            .map_err(|e| geoengine_operators::error::Error::MetaData {
                source: geoengine_error::ClassifiedBox::boxed(e),
            })?
        {
            // answered like an unknown dataset, so that it does not reveal that it exists
            return Err(geoengine_operators::error::Error::UnknownDatasetId);
        }

        let stmt = tx
            .prepare(
                "
            SELECT
                d.meta_data
            FROM
                user_permitted_datasets p JOIN datasets d
                    ON (p.dataset_id = d.id)
            WHERE
                d.id = $1 AND p.user_id = $2
            LIMIT 
                1",
            )
            .await
            .map_err(|e| geoengine_operators::error::Error::MetaData {
                source: Box::new(e),
            })?;

        let row = tx
            .query_opt(&stmt, &[&id, &self.session.user.id])
            .await
            .map_err(|e| geoengine_operators::error::Error::MetaData {
                source: Box::new(e),
            })?
            .ok_or(geoengine_operators::error::Error::UnknownDatasetId)?;

        let meta_data: MetaDataDefinition = try_get_dataset_by_index_operators(&row, 0, &id)?;

        Ok(match meta_data {
            MetaDataDefinition::GdalMetaDataRegular(m) => Box::new(m),
            MetaDataDefinition::GdalStatic(m) => Box::new(m),
            MetaDataDefinition::GdalMetaDataList(m) => Box::new(m),
            MetaDataDefinition::GdalMetadataNetCdfCf(m) => Box::new(m),
            _ => return Err(geoengine_operators::error::Error::DataIdTypeMissMatch),
        })
    }
}

impl<Tls> PostgresDb<Tls>
where
    Tls: MakeTlsConnect<Socket> + Clone + Send + Sync + 'static + std::fmt::Debug,
    <Tls as MakeTlsConnect<Socket>>::Stream: Send + Sync,
    <Tls as MakeTlsConnect<Socket>>::TlsConnect: Send,
    <<Tls as MakeTlsConnect<Socket>>::TlsConnect as TlsConnect<Socket>>::Future: Send,
{
    /// The meta data and data path of a dataset the session may read.
    async fn meta_data_and_data_path(
        &self,
        id: DatasetId,
    ) -> geoengine_operators::util::Result<(MetaDataDefinition, DataPath)> {
        let mut conn = self.conn_pool.get().await.map_err(|e| {
            geoengine_operators::error::Error::MetaData {
                source: Box::new(e),
            }
        })?;
        let tx = conn.build_transaction().start().await.map_err(|e| {
            geoengine_operators::error::Error::MetaData {
                source: Box::new(e),
            }
        })?;

        if !self
            .has_permission_in_tx(id, Permission::Read, &tx)
            .await
            .map_err(|e| geoengine_operators::error::Error::MetaData {
                source: geoengine_error::ClassifiedBox::boxed(e),
            })?
        {
            // answered like an unknown dataset, so that it does not reveal that it exists
            return Err(geoengine_operators::error::Error::UnknownDatasetId);
        }

        let stmt = tx
            .prepare(indoc! {"
                    SELECT
                        d.meta_data, d.data_path
                    FROM
                        user_permitted_datasets p JOIN datasets d
                            ON (p.dataset_id = d.id)
                    WHERE
                        d.id = $1 AND p.user_id = $2
                    LIMIT
                        1
                "})
            .await
            .map_err(|e| geoengine_operators::error::Error::MetaData {
                source: Box::new(e),
            })?;

        let row = tx
            .query_opt(&stmt, &[&id, &self.session.user.id])
            .await
            .map_err(|e| geoengine_operators::error::Error::MetaData {
                source: Box::new(e),
            })?
            .ok_or(geoengine_operators::error::Error::UnknownDatasetId)?;

        let meta_data: MetaDataDefinition = try_get_dataset_by_index_operators(&row, 0, &id)?;
        let data_path: DataPath = try_get_dataset_by_index_operators(&row, 1, &id)?;

        Ok((meta_data, data_path))
    }
}

#[async_trait]
impl<Tls> MetaDataProvider<MdLoadingInfo, RasterResultDescriptor, MdLoadingInfoQueryRectangle>
    for PostgresDb<Tls>
where
    Tls: MakeTlsConnect<Socket> + Clone + Send + Sync + 'static + std::fmt::Debug,
    <Tls as MakeTlsConnect<Socket>>::Stream: Send + Sync,
    <Tls as MakeTlsConnect<Socket>>::TlsConnect: Send,
    <<Tls as MakeTlsConnect<Socket>>::TlsConnect as TlsConnect<Socket>>::Future: Send,
{
    async fn meta_data(
        &self,
        data_id: &DataId,
    ) -> geoengine_operators::util::Result<
        Box<dyn MetaData<MdLoadingInfo, RasterResultDescriptor, MdLoadingInfoQueryRectangle>>,
    > {
        let id = data_id
            .internal()
            .ok_or(geoengine_operators::error::Error::DataIdTypeMissMatch)?;

        let (meta_data, data_path) = self.meta_data_and_data_path(id).await?;

        let MetaDataDefinition::GdalMdMetaData(m) = meta_data else {
            return Err(geoengine_operators::error::Error::DataIdTypeMissMatch);
        };
        let GdalMdMetaData {
            result_descriptor,
            variables,
            presentation,
            cache_ttl,
        } = m;

        Ok(Box::new(MdGdalLoadingInfoProvider {
            dataset_id: id,
            result_descriptor,
            variables,
            presentation,
            dataset_cache_ttl: cache_ttl,
            data_path,
            db: self.clone(),
        }))
    }
}

#[derive(Debug, Clone)]
pub struct MdGdalLoadingInfoProvider<Tls>
where
    Tls: MakeTlsConnect<Socket> + Clone + Send + Sync + 'static + std::fmt::Debug,
    <Tls as MakeTlsConnect<Socket>>::Stream: Send + Sync,
    <Tls as MakeTlsConnect<Socket>>::TlsConnect: Send,
    <<Tls as MakeTlsConnect<Socket>>::TlsConnect as TlsConnect<Socket>>::Future: Send,
{
    dataset_id: DatasetId,
    result_descriptor: RasterResultDescriptor,
    variables: Vec<MdVariable>,
    presentation: MdPresentation,
    dataset_cache_ttl: Option<geoengine_datatypes::primitives::CacheTtlSeconds>,
    data_path: DataPath,
    db: PostgresDb<Tls>,
}

#[async_trait]
impl<Tls> MultiBandGdalMetaDataProvider for PostgresDb<Tls>
where
    Tls: MakeTlsConnect<Socket> + Clone + Send + Sync + 'static + std::fmt::Debug,
    <Tls as MakeTlsConnect<Socket>>::Stream: Send + Sync,
    <Tls as MakeTlsConnect<Socket>>::TlsConnect: Send,
    <<Tls as MakeTlsConnect<Socket>>::TlsConnect as TlsConnect<Socket>>::Future: Send,
{
    async fn multi_band_gdal_meta_data(
        &self,
        data_id: &DataId,
    ) -> geoengine_operators::util::Result<Box<dyn MultiBandGdalMetaData>> {
        let id = data_id
            .internal()
            .ok_or(geoengine_operators::error::Error::DataIdTypeMissMatch)?;

        let (meta_data, data_path) = self.meta_data_and_data_path(id).await?;

        let (result_descriptor, dataset_cache_ttl) = match meta_data {
            MetaDataDefinition::GdalMultiBand(b) => (b.result_descriptor, b.cache_ttl),
            _ => return Err(geoengine_operators::error::Error::DataIdTypeMissMatch),
        };

        let part_steps = get_config_element::<DatasetService>()
            .map_err(|e| geoengine_operators::error::Error::MetaData {
                source: geoengine_error::ClassifiedBox::boxed(e),
            })?
            .loading_info_part_steps
            .max(1);

        Ok(Box::new(MultiBandGdalLoadingInfoProvider {
            dataset_id: id,
            result_descriptor,
            dataset_cache_ttl,
            data_path,
            part_steps,
            db: self.clone(),
        }))
    }
}

#[derive(Debug, Clone)]
pub struct MultiBandGdalLoadingInfoProvider<Tls>
where
    Tls: MakeTlsConnect<Socket> + Clone + Send + Sync + 'static + std::fmt::Debug,
    <Tls as MakeTlsConnect<Socket>>::Stream: Send + Sync,
    <Tls as MakeTlsConnect<Socket>>::TlsConnect: Send,
    <<Tls as MakeTlsConnect<Socket>>::TlsConnect as TlsConnect<Socket>>::Future: Send,
{
    dataset_id: DatasetId,
    result_descriptor: RasterResultDescriptor,
    dataset_cache_ttl: Option<geoengine_datatypes::primitives::CacheTtlSeconds>,
    data_path: DataPath,
    /// The most time steps of one answer, see `loading_info_part_steps` in the settings.
    part_steps: usize,
    db: PostgresDb<Tls>,
}

async fn create_gap_free_time_steps<Tls>(
    dataset_id: DatasetId,
    query_time: TimeInterval,
    conn: &PooledConnection<'_, PostgresConnectionManager<Tls>>,
) -> Result<Box<dyn Iterator<Item = Result<TimeInterval>> + Send>>
where
    Tls: MakeTlsConnect<Socket> + Clone + Send + Sync + 'static + std::fmt::Debug,
    <Tls as MakeTlsConnect<Socket>>::Stream: Send + Sync,
    <Tls as MakeTlsConnect<Socket>>::TlsConnect: Send,
    <<Tls as MakeTlsConnect<Socket>>::TlsConnect as TlsConnect<Socket>>::Future: Send,
{
    // determine the regularity of the dataset
    let time_dim = resolve_time_dim(dataset_id, &**conn).await?;

    // fill the gaps before, between and after the data tiles to fully cover the query time range
    match time_dim {
        TimeDimension::Regular(regular_time_dimension) => {
            // we do not even need to know the existing tile's time steps here, since the steps are
            // regular, and they are built as the caller reads them
            Ok(Box::new(
                std::iter::empty::<Result<TimeInterval>>()
                    .try_time_regular_range_fill(regular_time_dimension, query_time),
            ))
        }
        TimeDimension::Irregular => {
            // query all time steps inside the query, across all spatial tiles and bands
            // shortcut: reads the distinct times of the whole query at once, bounded by the stored
            // tiles; read them with a cursor if a dataset has millions of distinct times
            let time_steps = collect_timesteps_in_query(dataset_id, query_time, conn)
                .await?
                .into_iter()
                .map(Result::Ok)
                .collect::<Vec<Result<TimeInterval>>>();

            // determine the time range to cover by finding the last tile before, and the first tile after the `time_steps`
            let (start, end) = if let Some(Ok(first_time)) = time_steps.first()
                && let Some(Ok(last_time)) = time_steps.last()
            {
                let start = if first_time.start() > query_time.start() {
                    resolve_first_time_end_before(dataset_id, conn, first_time.start()).await?
                } else {
                    query_time.start()
                };

                let end = if last_time.end() < query_time.end() {
                    resolve_first_time_start_after(dataset_id, conn, last_time.end()).await?
                } else {
                    query_time.end()
                };

                (start, end)
            } else {
                let start =
                    resolve_first_time_end_before(dataset_id, conn, query_time.start()).await?;
                let end =
                    resolve_first_time_start_after(dataset_id, conn, query_time.end()).await?;

                (start, end)
            };

            Ok(Box::new(
                time_steps
                    .into_iter()
                    .try_time_irregular_range_fill(TimeInterval::new(start, end)?),
            ))
        }
    }
}

async fn resolve_first_time_end_before<Tls>(
    dataset_id: DatasetId,
    conn: &PooledConnection<'_, PostgresConnectionManager<Tls>>,
    start: TimeInstance,
) -> Result<TimeInstance>
where
    Tls: MakeTlsConnect<Socket> + Clone + Send + Sync + 'static + std::fmt::Debug,
    <Tls as MakeTlsConnect<Socket>>::Stream: Send + Sync,
    <Tls as MakeTlsConnect<Socket>>::TlsConnect: Send,
    <<Tls as MakeTlsConnect<Socket>>::TlsConnect as TlsConnect<Socket>>::Future: Send,
{
    let rows = conn
        .query(
            "
                SELECT DISTINCT
                    (time).end
                FROM
                    dataset_tiles
                WHERE
                    dataset_id = $1 AND (time).end <= $2
                ORDER BY
                (time).end DESC
                LIMIT 1",
            &[&dataset_id, &start],
        )
        .await
        .map_err(|e| geoengine_operators::error::Error::MetaData {
            source: Box::new(e),
        })?;
    Ok(if let Some(row) = rows.first() {
        row.get(0)
    } else {
        TimeInstance::MIN
    })
}

async fn resolve_first_time_start_after<Tls>(
    dataset_id: DatasetId,
    conn: &PooledConnection<'_, PostgresConnectionManager<Tls>>,
    end: TimeInstance,
) -> Result<TimeInstance>
where
    Tls: MakeTlsConnect<Socket> + Clone + Send + Sync + 'static + std::fmt::Debug,
    <Tls as MakeTlsConnect<Socket>>::Stream: Send + Sync,
    <Tls as MakeTlsConnect<Socket>>::TlsConnect: Send,
    <<Tls as MakeTlsConnect<Socket>>::TlsConnect as TlsConnect<Socket>>::Future: Send,
{
    let rows = conn
        .query(
            "
            SELECT DISTINCT
                (time).start
            FROM
                dataset_tiles
            WHERE
                dataset_id = $1 AND (time).start >= $2
            ORDER BY
            (time).start ASC
            LIMIT 1",
            &[&dataset_id, &end],
        )
        .await
        .map_err(|e| geoengine_operators::error::Error::MetaData {
            source: Box::new(e),
        })?;

    Ok(if let Some(row) = rows.first() {
        row.get(0)
    } else {
        TimeInstance::MAX
    })
}

/// Reads the time dimension of a dataset's result descriptor. Takes any client so that both
/// the pooled query path and an open transaction can share it.
async fn resolve_time_dim(
    dataset_id: DatasetId,
    conn: &impl GenericClient,
) -> Result<TimeDimension> {
    let time_dim: TimeDimension = conn
        .query_one(
            r#"
        SELECT (result_descriptor).raster."time".dimension
        FROM datasets
        WHERE id = $1;
    "#,
            &[&dataset_id],
        )
        .await?
        .get(0);
    Ok(time_dim)
}

async fn collect_timesteps_in_query<Tls>(
    dataset_id: DatasetId,
    query_time: TimeInterval,
    conn: &PooledConnection<'_, PostgresConnectionManager<Tls>>,
) -> Result<Vec<TimeInterval>>
where
    Tls: MakeTlsConnect<Socket> + Clone + Send + Sync + 'static + std::fmt::Debug,
    <Tls as MakeTlsConnect<Socket>>::Stream: Send + Sync,
    <Tls as MakeTlsConnect<Socket>>::TlsConnect: Send,
    <<Tls as MakeTlsConnect<Socket>>::TlsConnect as TlsConnect<Socket>>::Future: Send,
{
    let rows = conn
        .query(
            "
            SELECT DISTINCT
                time, (time).start
            FROM
                dataset_tiles
            WHERE
                dataset_id = $1 AND time_interval_intersects(time, $2)
            ORDER BY
               (time).start",
            &[&dataset_id, &query_time],
        )
        .await
        .map_err(|e| geoengine_operators::error::Error::MetaData {
            source: Box::new(e),
        })?;

    let time_steps: Vec<TimeInterval> = rows.into_iter().map(|row| row.get(0)).collect();

    Ok(time_steps)
}

#[async_trait]
impl<Tls> MultiBandGdalMetaData for MultiBandGdalLoadingInfoProvider<Tls>
where
    Tls: MakeTlsConnect<Socket> + Clone + Send + Sync + 'static + std::fmt::Debug,
    <Tls as MakeTlsConnect<Socket>>::Stream: Send + Sync,
    <Tls as MakeTlsConnect<Socket>>::TlsConnect: Send,
    <<Tls as MakeTlsConnect<Socket>>::TlsConnect as TlsConnect<Socket>>::Future: Send,
{
    async fn result_descriptor(
        &self,
    ) -> Result<RasterResultDescriptor, geoengine_operators::error::Error> {
        Ok(self.result_descriptor.clone())
    }

    async fn time_steps(
        &self,
        time: TimeInterval,
    ) -> geoengine_operators::util::Result<
        BoxStream<'static, geoengine_operators::util::Result<TimeInterval>>,
    > {
        let conn = self.db.conn_pool.get().await.map_err(|e| {
            geoengine_operators::error::Error::MetaData {
                source: Box::new(e),
            }
        })?;
        let time_steps = create_gap_free_time_steps(self.dataset_id, time, &conn)
            .await
            .map_err(|e| geoengine_operators::error::Error::MetaData {
                source: geoengine_error::ClassifiedBox::boxed(e),
            })?;
        Ok(stream::iter(time_steps)
            .map_err(|e| geoengine_operators::error::Error::MetaData {
                source: geoengine_error::ClassifiedBox::boxed(e),
            })
            .boxed())
    }

    async fn loading_info(
        &self,
        query: MultiBandGdalLoadingInfoQueryRectangle,
    ) -> Result<MultiBandGdalLoadingInfo, geoengine_operators::error::Error> {
        // NOTE: we query only the files that are needed for answering the query, but to retrieve ALL the time steps in the query we have to consider the whole world and not the restrained bbox

        let conn = self.db.conn_pool.get().await.map_err(|e| {
            geoengine_operators::error::Error::MetaData {
                source: Box::new(e),
            }
        })?;

        let time_steps = create_gap_free_time_steps(
            self.dataset_id,
            query.query_rectangle.time_interval(),
            &conn,
        )
        .await
        .map_err(|e| geoengine_operators::error::Error::MetaData {
            source: geoengine_error::ClassifiedBox::boxed(e),
        })?;

        // A long time range is answered in parts of `part_steps` time steps, so the source does
        // not hold the files of all steps at once. The first part is read here, on the connection
        // of the time steps, so a query of few steps takes one connection as before. The files of
        // each later part are read when the source gets there.
        let mut parts = stream::iter(time_steps)
            .try_chunks(self.part_steps)
            .map_err(|e| geoengine_operators::error::Error::MetaData {
                source: geoengine_error::ClassifiedBox::boxed(e.1),
            });
        let Some(first) = parts.try_next().await? else {
            return Ok(stream::empty().boxed());
        };
        let first = self.part(&conn, first, &query).await?;
        drop(conn);

        let provider = self.clone();
        let rest = parts.and_then(move |time_steps| {
            let provider = provider.clone();
            let query = query.clone();
            async move {
                let conn = provider.db.conn_pool.get().await.map_err(|e| {
                    geoengine_operators::error::Error::MetaData {
                        source: Box::new(e),
                    }
                })?;
                provider.part(&conn, time_steps, &query).await
            }
        });

        Ok(stream::once(future::ready(Ok(first))).chain(rest).boxed())
    }

    async fn footprints(
        &self,
        query: QueryRectangle<geoengine_datatypes::primitives::SpatialPartition2D, BandSelection>,
        _detail: FootprintDetail,
    ) -> Result<MultiBandGdalFootprints, geoengine_operators::error::Error> {
        let conn = self.db.conn_pool.get().await.map_err(|e| {
            geoengine_operators::error::Error::MetaData {
                source: Box::new(e),
            }
        })?;
        let time_steps = create_gap_free_time_steps(self.dataset_id, query.time_interval(), &conn)
            .await
            .map_err(|e| geoengine_operators::error::Error::MetaData {
                source: geoengine_error::ClassifiedBox::boxed(e),
            })?;
        drop(conn);

        // in the parts of `loading_info`, so a long time range does not hold the areas of all steps
        let provider = self.clone();
        Ok(stream::iter(time_steps)
            .try_chunks(self.part_steps)
            .map_err(|e| geoengine_operators::error::Error::MetaData {
                source: geoengine_error::ClassifiedBox::boxed(e.1),
            })
            .and_then(move |time_steps| {
                let provider = provider.clone();
                let query = query.clone();
                async move { provider.footprints_part(time_steps, &query).await }
            })
            .boxed())
    }

    fn box_clone(&self) -> Box<dyn MultiBandGdalMetaData> {
        Box::new(self.clone())
    }
}

impl<Tls> MultiBandGdalLoadingInfoProvider<Tls>
where
    Tls: MakeTlsConnect<Socket> + Clone + Send + Sync + 'static + std::fmt::Debug,
    <Tls as MakeTlsConnect<Socket>>::Stream: Send + Sync,
    <Tls as MakeTlsConnect<Socket>>::TlsConnect: Send,
    <<Tls as MakeTlsConnect<Socket>>::TlsConnect as TlsConnect<Socket>>::Future: Send,
{
    /// One part of the answer to `query`: some of its time steps in a row and their files.
    async fn part(
        &self,
        conn: &PooledConnection<'_, PostgresConnectionManager<Tls>>,
        time_steps: Vec<TimeInterval>,
        query: &MultiBandGdalLoadingInfoQueryRectangle,
    ) -> Result<MultiBandGdalLoadingInfoPart, geoengine_operators::error::Error> {
        let files_time = files_time(query.query_rectangle.time_interval(), &time_steps)?;

        let rows = conn
            .query(
                "
        SELECT
            bbox, time, band, z_index, gdal_params
        FROM
            dataset_tiles
        WHERE
            dataset_id = $1 AND 
            spatial_partition2d_intersects(bbox, $2) AND
            time_interval_intersects(time, $3) AND
            band = ANY($4)
        ORDER BY
            (time).start, band, z_index",
                &[
                    &self.dataset_id,
                    &query.query_rectangle.spatial_bounds(),
                    &files_time,
                    &query.query_rectangle.attributes().as_slice(),
                ],
            )
            .await
            .map_err(|e| geoengine_operators::error::Error::MetaData {
                source: Box::new(e),
            })?;

        // Resolve the base path once before the tile loop to avoid repeated volume lookups
        let base_path = self.data_path.resolve_base_path().map_err(|e| {
            geoengine_operators::error::Error::MetaData {
                source: geoengine_error::ClassifiedBox::boxed(e),
            }
        })?;

        let files: Vec<TileFile> = rows
            .into_iter()
            .map(|row| {
                let mut params: GdalDatasetParameters = row.get(4);
                if let Some(ref base_path) = base_path {
                    params.file_path = base_path.join(&params.file_path);
                }
                TileFile {
                    spatial_partition: row.get(0),
                    time: row.get(1),
                    band: row.get(2),
                    z_index: row.get(3),
                    params,
                }
            })
            .collect();

        Ok(MultiBandGdalLoadingInfoPart::new(
            time_steps,
            files,
            self.dataset_cache_ttl, // fall back to the dataset TTL, then the context default
        ))
    }

    /// Where some time steps in a row have data: the areas of their files. Unlike [`Self::part`]
    /// it reads only the area and time of each file, not how to open it.
    async fn footprints_part(
        &self,
        time_steps: Vec<TimeInterval>,
        query: &QueryRectangle<geoengine_datatypes::primitives::SpatialPartition2D, BandSelection>,
    ) -> Result<Vec<StepFootprint>, geoengine_operators::error::Error> {
        let conn = self.db.conn_pool.get().await.map_err(|e| {
            geoengine_operators::error::Error::MetaData {
                source: Box::new(e),
            }
        })?;
        // in a fixed order, as merging the boxes of a step with many files depends on it
        let rows = conn
            .query(
                "
        SELECT
            bbox, time
        FROM
            dataset_tiles
        WHERE
            dataset_id = $1 AND
            spatial_partition2d_intersects(bbox, $2) AND
            time_interval_intersects(time, $3) AND
            band = ANY($4)
        ORDER BY
            (time).start, band, z_index, id",
                &[
                    &self.dataset_id,
                    &query.spatial_bounds(),
                    &files_time(query.time_interval(), &time_steps)?,
                    &query.attributes().as_slice(),
                ],
            )
            .await
            .map_err(|e| geoengine_operators::error::Error::MetaData {
                source: Box::new(e),
            })?;
        let files: Vec<(
            geoengine_datatypes::primitives::SpatialPartition2D,
            TimeInterval,
        )> = rows
            .into_iter()
            .map(|row| (row.get(0), row.get(1)))
            .collect();

        Ok(time_steps
            .into_iter()
            .map(|time| StepFootprint {
                time,
                areas: files
                    .iter()
                    .filter(|(_, file_time)| time.intersects(file_time))
                    .map(|(area, _)| *area)
                    .collect(),
            })
            .collect())
    }
}

/// The queried time within the time steps of a part.
fn files_time(
    query_time: TimeInterval,
    time_steps: &[TimeInterval],
) -> Result<TimeInterval, geoengine_operators::error::Error> {
    Ok(match (time_steps.first(), time_steps.last()) {
        (Some(first), Some(last)) => TimeInterval::new(
            query_time.start().max(first.start()),
            query_time.end().min(last.end()),
        )?,
        _ => query_time,
    })
}

impl<Tls> MdGdalLoadingInfoProvider<Tls>
where
    Tls: MakeTlsConnect<Socket> + Clone + Send + Sync + 'static + std::fmt::Debug,
    <Tls as MakeTlsConnect<Socket>>::Stream: Send + Sync,
    <Tls as MakeTlsConnect<Socket>>::TlsConnect: Send,
    <<Tls as MakeTlsConnect<Socket>>::TlsConnect as TlsConnect<Socket>>::Future: Send,
{
    /// The dataset's time axis over `query`: the union of the slices of the files that `query`
    /// touches, across all bands, gap-filled. Only the two time columns are read. As the rows
    /// are filtered by time, the boundaries of a gap step at the edge of `query` follow `query`.
    async fn dataset_time_axis(
        &self,
        query: TimeInterval,
    ) -> Result<Vec<TimeInterval>, geoengine_operators::error::Error> {
        let conn = self.db.conn_pool.get().await.map_err(|e| {
            geoengine_operators::error::Error::MetaData {
                source: Box::new(e),
            }
        })?;

        // Not filtered by bbox or band: the axis is a property of the dataset. Every band's
        // rows are read, so a file one variable lacks still contributes its steps. Filtered by
        // time like the multi-band time query, so a gap at the query's edge is filled from that
        // edge.
        let rows = conn
            .query(
                indoc! {"
                    SELECT DISTINCT
                        time_steps
                    FROM
                        dataset_md_tiles
                    WHERE
                        dataset_id = $1 AND time_interval_intersects(time, $2)
                "},
                &[&self.dataset_id, &query],
            )
            .await
            .map_err(|e| geoengine_operators::error::Error::MetaData {
                source: Box::new(e),
            })?;

        let times: Vec<Vec<TimeInterval>> = rows.iter().map(|row| row.get(0)).collect();

        // `try_time_irregular_range_fill` *extends* coverage to `query` but never clips the
        // source intervals to it, so a row's whole axis (8760 hourly slices for a year) would
        // come back for a one-hour window. The gap fills all intersect `query` by construction,
        // so filtering keeps them.
        md_time_axis(&times, query)
            .map(|steps| {
                steps
                    .into_iter()
                    .filter(|step| step.intersects(&query))
                    .collect()
            })
            .map_err(|e| geoengine_operators::error::Error::MetaData {
                source: geoengine_error::ClassifiedBox::boxed(e),
            })
    }

    /// The dataset's files that `query` touches, placed on `time_steps`.
    async fn md_files(
        &self,
        query: &RasterQueryRectangle,
        time_steps: &[TimeInterval],
    ) -> Result<Vec<MdDatasetFile>, geoengine_operators::error::Error> {
        // Unlike `MultiBandGdalLoadingInfoProvider`, one MD row spans a whole file, so the
        // time and band filters narrow this far more than the bbox filter does.

        let conn = self.db.conn_pool.get().await.map_err(|e| {
            geoengine_operators::error::Error::MetaData {
                source: Box::new(e),
            }
        })?;

        // Resolve the base path once before the row loop to avoid repeated volume lookups
        let base_path = self.data_path.resolve_base_path().map_err(|e| {
            geoengine_operators::error::Error::MetaData {
                source: geoengine_error::ClassifiedBox::boxed(e),
            }
        })?;

        // `dataset_md_tiles.bbox` is stored raw, while a `RasterQueryRectangle` carries grid
        // coordinates of the presented grid. The query box goes through the transform of the
        // presented dataset grid (a south-up grid flips around the dataset's rows, not the
        // query's), then is split into the raw windows that hold it (one, or two across the seam).
        let presented_geo_transform =
            presented_raster_descriptor(self.result_descriptor.clone(), self.presentation)
                .spatial_grid_descriptor()
                .geo_transform();
        let query_partition =
            SpatialGridDefinition::new(presented_geo_transform, query.spatial_bounds())
                .spatial_partition();
        let raw_grid = SpatialGridDefinition::new(
            self.result_descriptor
                .spatial_grid_descriptor()
                .geo_transform(),
            query.spatial_bounds(),
        );
        let windows = self.presentation.raw_partitions(&raw_grid, query_partition);
        let first = windows.first().copied().unwrap_or(query_partition);
        let second = windows.last().copied().unwrap_or(query_partition);

        let rows = conn
            .query(
                indoc! {"
                    SELECT
                        z_index, band, array_name, array_group, time_steps, gdal_params
                    FROM
                        dataset_md_tiles
                    WHERE
                        dataset_id = $1 AND
                        (spatial_partition2d_intersects(bbox, $2) OR spatial_partition2d_intersects(bbox, $5)) AND
                        time_interval_intersects(time, $3) AND
                        band = ANY($4)
                    ORDER BY
                        band, (time).start, z_index, id
                "},
                &[
                    &self.dataset_id,
                    &first,
                    &query.time_interval(),
                    &query.attributes().as_slice(),
                    &second,
                ],
            )
            .await
            .map_err(|e| geoengine_operators::error::Error::MetaData {
                source: Box::new(e),
            })?;

        Ok(md_files_from_rows(
            rows,
            base_path.as_deref(),
            query.time_interval(),
            time_steps,
        ))
    }
}

#[async_trait]
impl<Tls> MetaData<MdLoadingInfo, RasterResultDescriptor, MdLoadingInfoQueryRectangle>
    for MdGdalLoadingInfoProvider<Tls>
where
    Tls: MakeTlsConnect<Socket> + Clone + Send + Sync + 'static + std::fmt::Debug,
    <Tls as MakeTlsConnect<Socket>>::Stream: Send + Sync,
    <Tls as MakeTlsConnect<Socket>>::TlsConnect: Send,
    <<Tls as MakeTlsConnect<Socket>>::TlsConnect as TlsConnect<Socket>>::Future: Send,
{
    async fn loading_info(
        &self,
        query: MdLoadingInfoQueryRectangle,
    ) -> Result<MdLoadingInfo, geoengine_operators::error::Error> {
        // the axis spans all bands, so it is the same whichever bands the query selects
        let time_steps = self
            .dataset_time_axis(query.query_rectangle.time_interval())
            .await?;
        // a time query needs only the steps, not the file rows
        let files = if query.fetch_files {
            self.md_files(&query.query_rectangle, &time_steps).await?
        } else {
            vec![]
        };

        MdLoadingInfo::new(
            time_steps,
            files,
            self.variables.clone(),
            self.dataset_cache_ttl, // fall back to the dataset TTL, then the context default
            self.presentation,
        )
        .map_err(|e| geoengine_operators::error::Error::MetaData {
            source: geoengine_error::ClassifiedBox::boxed(e),
        })
    }

    async fn result_descriptor(
        &self,
    ) -> Result<RasterResultDescriptor, geoengine_operators::error::Error> {
        // the stored descriptor holds the raw grid, so a wrapped dataset is presented here
        Ok(presented_raster_descriptor(
            self.result_descriptor.clone(),
            self.presentation,
        ))
    }

    fn box_clone(
        &self,
    ) -> Box<dyn MetaData<MdLoadingInfo, RasterResultDescriptor, MdLoadingInfoQueryRectangle>> {
        Box::new(self.clone())
    }
}

/// Turns `dataset_md_tiles` rows into the files of a loading info, placed on `time_steps`.
///
/// `time_steps` is the dataset's axis (all bands) clipped to `query_time`. A file's `z_start`
/// is its position in that axis, derived from its first in-window slice's start rather than
/// from a running slice count: a gap shifts every later file, and a running count would
/// silently return the wrong slice for every date after it.
fn md_files_from_rows(
    rows: Vec<tokio_postgres::Row>,
    base_path: Option<&std::path::Path>,
    query_time: TimeInterval,
    time_steps: &[TimeInterval],
) -> Vec<MdDatasetFile> {
    let mut files: Vec<MdDatasetFile> = Vec::with_capacity(rows.len());

    for row in rows {
        let mut params: GdalDatasetParameters = row.get(5);

        if let Some(base_path) = base_path {
            params.file_path = base_path.join(&params.file_path);
        }

        let intervals: Vec<TimeInterval> = row.get(4);
        // a file with no slice in the window keeps `z_start == z_end`, which `z_slices` skips
        let (z_start, z_end, local_offset) =
            match intervals.iter().position(|iv| iv.intersects(&query_time)) {
                Some(first) => {
                    let in_window_count = intervals[first..]
                        .iter()
                        .take_while(|iv| iv.intersects(&query_time))
                        .count();
                    let z_start =
                        time_steps.partition_point(|step| step.start() < intervals[first].start());
                    (z_start, z_start + in_window_count, first)
                }
                None => (0, 0, 0),
            };

        files.push(MdDatasetFile {
            params,
            array_name: row.get(2),
            group: row.get(3),
            z_start,
            z_end,
            local_offset,
            output_band: row.get(1),
            z_index: row.get(0),
        });
    }

    files
}

/// The dataset's time axis: the union of every file's per-slice intervals, gap-filled to cover
/// `query_time`.
///
/// The rows come in no particular order, while `md_files_from_rows` needs a sorted axis for its
/// `partition_point`. Equal neighbours are the same step stored once per spatial piece (or per
/// overlapping file), so collapsing them keeps one step instead of N, which would otherwise
/// leave every file but the first realigned onto one index and the rest of the axis as gap
/// tiles.
fn md_time_axis(
    times: &[Vec<TimeInterval>],
    query_time: TimeInterval,
) -> Result<Vec<TimeInterval>> {
    md_time_steps_union(times)
        .map_err(|(first, second)| {
            geoengine_operators::error::Error::from(
                geoengine_operators::source::MultiDimensionalGdalSourceError::OverlappingTimeSteps {
                    first,
                    second,
                },
            )
        })?
        .into_iter()
        .map(Result::Ok)
        .try_time_irregular_range_fill(query_time)
        .collect()
}

/// The distinct steps of `times` in ascending order. Steps that overlap without being equal (e.g.
/// bands with different steps) have no z index on a shared axis, `md_files_from_rows` would place
/// files onto the wrong steps; the error is the first such pair.
fn md_time_steps_union(
    times: &[Vec<TimeInterval>],
) -> std::result::Result<Vec<TimeInterval>, (TimeInterval, TimeInterval)> {
    let mut steps: Vec<TimeInterval> = times.iter().flatten().copied().collect();
    steps.sort_by_key(TimeInterval::start);
    steps.dedup();
    match steps.windows(2).find(|pair| pair[0].intersects(&pair[1])) {
        Some(pair) => Err((pair[0], pair[1])),
        None => Ok(steps),
    }
}

#[derive(Debug, Clone, PartialEq, ToSql, FromSql)]
struct TileKey {
    time: crate::api::model::datatypes::TimeInterval,
    bbox: SpatialPartition2D,
    band: u32,
    z_index: i64,
}

identifier!(DatasetTileId);

#[derive(Debug, Clone, PartialEq, ToSql, FromSql)]
struct TileEntry {
    id: DatasetTileId,
    dataset_id: DatasetId,
    time: crate::api::model::datatypes::TimeInterval,
    bbox: SpatialPartition2D,
    band: u32,
    z_index: i64,
    gdal_params: GdalDatasetParameters,
}

#[derive(Debug, Clone, PartialEq, ToSql, FromSql)]
struct MdTileKey {
    band: u32,
    file_path: String,
    array_group: Option<String>,
    array_name: String,
}

identifier!(DatasetMdTileId);

#[derive(Debug, Clone, PartialEq, ToSql, FromSql)]
struct MdTileEntry {
    id: DatasetMdTileId,
    dataset_id: DatasetId,
    time: crate::api::model::datatypes::TimeInterval,
    bbox: SpatialPartition2D,
    band: u32,
    z_index: i64,
    array_name: String,
    array_group: Option<String>,
    time_steps: Vec<crate::api::model::datatypes::TimeInterval>,
    gdal_params: GdalDatasetParameters,
}

#[async_trait]
impl<Tls> DatasetStore for PostgresDb<Tls>
where
    Tls: MakeTlsConnect<Socket> + Clone + Send + Sync + 'static + std::fmt::Debug,
    <Tls as MakeTlsConnect<Socket>>::Stream: Send + Sync,
    <Tls as MakeTlsConnect<Socket>>::TlsConnect: Send,
    <<Tls as MakeTlsConnect<Socket>>::TlsConnect as TlsConnect<Socket>>::Future: Send,
{
    async fn add_dataset(
        &self,
        dataset: AddDataset,
        meta_data: MetaDataDefinition,
        data_path: Option<DataPath>,
    ) -> Result<DatasetIdAndName> {
        let id = DatasetId::new();
        let name = dataset.name.unwrap_or_else(|| DatasetName {
            namespace: Some(self.session.user.id.to_string()),
            name: id.to_string(),
        });

        tracing::info!(
            "Name" = %name,
            "Tags" = ?dataset.tags,
            "Adding dataset",
        );

        self.check_dataset_namespace(&name)?;

        // TODO: check `data_path` exists?

        let typed_meta_data = meta_data.to_typed_metadata();

        let mut conn = self.conn_pool.get().await?;

        let tx = conn.build_transaction().start().await?;

        tx.execute(
            "
                INSERT INTO datasets (
                    id,
                    name,
                    display_name,
                    description,
                    source_operator,
                    result_descriptor,
                    meta_data,
                    symbology,
                    provenance,
                    tags,
                    data_path
                )
                VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10::text[], $11)",
            &[
                &id,
                &name,
                &dataset.display_name,
                &dataset.description,
                &dataset.source_operator,
                &typed_meta_data.result_descriptor,
                typed_meta_data.meta_data,
                &dataset.symbology,
                &dataset.provenance,
                &dataset.tags,
                &data_path,
            ],
        )
        .await
        .map_unique_violation("datasets", "name", || error::Error::InvalidDatasetName)?;

        let stmt = tx
            .prepare(
                "
            INSERT INTO permissions (
                role_id,
                dataset_id,
                permission
            )
            VALUES ($1, $2, $3)",
            )
            .await?;

        tx.execute(
            &stmt,
            &[&RoleId::from(self.session.user.id), &id, &Permission::Owner],
        )
        .await?;

        tx.commit().await?;

        Ok(DatasetIdAndName { id, name })
    }

    async fn update_dataset(&self, dataset: DatasetId, update: UpdateDataset) -> Result<()> {
        // as in `add_dataset`, so that a rename cannot take or probe a name of another user
        self.check_dataset_namespace(&update.name)?;

        let mut conn = self.conn_pool.get().await?;

        let tx = conn.build_transaction().start().await?;

        self.ensure_permission_in_tx(dataset.into(), Permission::Owner, &tx)
            .await
            .boxed_context(crate::error::PermissionDb)?;

        tx.execute(
            "UPDATE datasets SET name = $2, display_name = $3, description = $4, tags = $5 WHERE id = $1;",
            &[
                &dataset,
                &update.name,
                &update.display_name,
                &update.description,
                &update.tags,
            ],
        )
        .await
        .map_unique_violation("datasets", "name", || {
            error::Error::DatasetNameAlreadyExists {
                dataset_name: update.name.to_string(),
            }
        })?;

        tx.commit().await?;

        Ok(())
    }

    async fn update_dataset_loading_info(
        &self,
        dataset: DatasetId,
        meta_data: &MetaDataDefinition,
    ) -> Result<()> {
        let mut conn = self.conn_pool.get().await?;

        let tx = conn.build_transaction().start().await?;

        self.ensure_permission_in_tx(dataset.into(), Permission::Owner, &tx)
            .await
            .boxed_context(crate::error::PermissionDb)?;

        let typed_meta_data = meta_data.to_typed_metadata();

        tx.execute(
            "UPDATE datasets SET meta_data = $2, result_descriptor = $3 WHERE id = $1;",
            &[&dataset, &meta_data, &typed_meta_data.result_descriptor],
        )
        .await?;

        tx.commit().await?;

        Ok(())
    }

    async fn update_dataset_symbology(
        &self,
        dataset: DatasetId,
        symbology: &Symbology,
    ) -> Result<()> {
        let mut conn = self.conn_pool.get().await?;

        let tx = conn.build_transaction().start().await?;

        self.ensure_permission_in_tx(dataset.into(), Permission::Owner, &tx)
            .await
            .boxed_context(crate::error::PermissionDb)?;

        tx.execute(
            "UPDATE datasets SET symbology = $2 WHERE id = $1;",
            &[&dataset, &symbology],
        )
        .await?;

        tx.commit().await?;

        Ok(())
    }

    async fn update_dataset_provenance(
        &self,
        dataset: DatasetId,
        provenance: &[Provenance],
    ) -> Result<()> {
        let mut conn = self.conn_pool.get().await?;

        let tx = conn.build_transaction().start().await?;

        self.ensure_permission_in_tx(dataset.into(), Permission::Owner, &tx)
            .await
            .boxed_context(crate::error::PermissionDb)?;

        tx.execute(
            "UPDATE datasets SET provenance = $2 WHERE id = $1;",
            &[&dataset, &provenance],
        )
        .await?;

        tx.commit().await?;

        Ok(())
    }

    async fn delete_dataset(&self, dataset_id: DatasetId) -> Result<()> {
        let mut conn = self.conn_pool.get().await?;
        let tx = conn.build_transaction().start().await?;

        self.ensure_permission_in_tx(dataset_id.into(), Permission::Owner, &tx)
            .await
            .boxed_context(crate::error::PermissionDb)?;

        let stmt = tx
            .prepare(
                "
        SELECT 
            TRUE
        FROM 
            user_permitted_datasets p JOIN datasets d 
                ON (p.dataset_id = d.id)
        WHERE 
            d.id = $1 AND p.user_id = $2 AND p.max_permission = 'Owner';",
            )
            .await?;

        let rows = tx
            .query(&stmt, &[&dataset_id, &self.session.user.id])
            .await?;

        if rows.is_empty() {
            return Err(Error::OperationRequiresOwnerPermission);
        }

        let stmt = tx.prepare("DELETE FROM datasets WHERE id = $1;").await?;

        tx.execute(&stmt, &[&dataset_id]).await?;

        tx.commit().await?;

        Ok(())
    }

    async fn add_dataset_tiles(
        &self,
        dataset: DatasetId,
        tiles: Vec<AddDatasetTile>,
    ) -> Result<()> {
        let mut conn = self.conn_pool.get().await?;
        let tx = conn.build_transaction().start().await?;

        self.ensure_permission_in_tx(dataset.into(), Permission::Owner, &tx)
            .await
            .boxed_context(crate::error::PermissionDb)?;

        lock_dataset_for_tiles(&tx, dataset).await?;

        validate_time(&tx, dataset, &tiles).await?;

        validate_z_index(&tx, dataset, &tiles).await?;

        batch_insert_tiles(&tx, dataset, &tiles).await?;

        update_dataset_extents(
            &tx,
            dataset,
            tiles.iter().map(|t| (t.spatial_partition, t.time.into())),
            "gdal_multi_band",
        )
        .await?;

        tx.commit().await?;

        Ok(())
    }

    async fn add_md_dataset_tiles(
        &self,
        dataset: DatasetId,
        tiles: Vec<AddDatasetMdTile>,
    ) -> Result<()> {
        let mut conn = self.conn_pool.get().await?;
        let tx = conn.build_transaction().start().await?;

        self.ensure_permission_in_tx(dataset.into(), Permission::Owner, &tx)
            .await
            .boxed_context(crate::error::PermissionDb)?;

        lock_dataset_for_tiles(&tx, dataset).await?;

        validate_md_tiles(&tx, dataset, &tiles).await?;

        validate_md_time_steps(&tx, dataset, &tiles).await?;

        batch_insert_md_tiles(&tx, dataset, &tiles).await?;

        validate_md_z_index(&tx, dataset, &tiles).await?;

        update_dataset_extents(
            &tx,
            dataset,
            tiles
                .iter()
                .map(|t| (t.spatial_partition, t.file_time_bounds().into())),
            "gdal_md_meta_data",
        )
        .await?;

        tx.commit().await?;

        Ok(())
    }
}

/// Serializes tile batches of one dataset, so each validates against the rows the others added
/// and extends the extents they wrote. Not FOR UPDATE, which conflicts with the tile FKs' KEY SHARE.
async fn lock_dataset_for_tiles(tx: &Transaction<'_>, dataset: DatasetId) -> Result<()> {
    tx.execute(
        "SELECT 1 FROM datasets WHERE id = $1 FOR NO KEY UPDATE",
        &[&dataset],
    )
    .await?;
    Ok(())
}

/// Rejects MD tiles that would duplicate an existing row or another tile of the batch.
///
/// A row is identified by its band and the array it reads: `(band, file_path, array_group,
/// array_name)`, the key of `dataset_md_tiles_unique_idx`. Unlike `validate_time`/
/// `validate_z_index` for multi-band tiles, times and footprints may overlap: one MD row spans
/// all of a file's slices, and a hole *between* files is gap-filled by `md_time_axis`. A hole
/// *inside* one file's own steps is rejected earlier, by `validate_md_tile`.
async fn validate_md_tiles(
    tx: &Transaction<'_>,
    dataset: DatasetId,
    tiles: &[AddDatasetMdTile],
) -> Result<()> {
    let tile_keys = tiles
        .iter()
        .map(|tile| MdTileKey {
            band: tile.band,
            file_path: tile.params.file_path.to_string_lossy().to_string(),
            array_group: tile.array_group.clone(),
            array_name: tile.array_name.clone(),
        })
        .collect::<Vec<_>>();

    // `None` and "" are the same group to the unique index
    let mut seen = HashSet::new();
    let duplicates_in_batch: Vec<String> = tile_keys
        .iter()
        .filter(|k| {
            !seen.insert((
                k.band,
                &k.file_path,
                k.array_group.as_deref().unwrap_or_default(),
                &k.array_name,
            ))
        })
        .map(|k| k.file_path.clone())
        .collect();
    if !duplicates_in_batch.is_empty() {
        return Err(Error::DuplicateMdTiles {
            files: duplicates_in_batch,
        });
    }

    let duplicates = tx
        .query(
            indoc! {r#"
                SELECT DISTINCT
                    (gdal_params).file_path
                FROM
                    dataset_md_tiles dt, unnest($2::"MdTileKey"[]) as tk
                WHERE
                    dataset_id = $1 AND
                    dt.band = tk.band AND
                    (dt.gdal_params).file_path = tk.file_path AND
                    COALESCE(dt.array_group, '') = COALESCE(tk.array_group, '') AND
                    dt.array_name = tk.array_name
                ;
            "#},
            &[&dataset, &tile_keys],
        )
        .await?;

    if !duplicates.is_empty() {
        return Err(Error::DuplicateMdTiles {
            files: duplicates.iter().map(|row| row.get(0)).collect(),
        });
    }

    Ok(())
}

/// Rejects MD tiles whose time steps overlap those of an existing row or another tile of the batch
/// without being equal: the files of a dataset share one time axis, so every query over such steps
/// would fail.
async fn validate_md_time_steps(
    tx: &Transaction<'_>,
    dataset: DatasetId,
    tiles: &[AddDatasetMdTile],
) -> Result<()> {
    let mut file_times: Vec<TimeInterval> = tiles
        .iter()
        .map(|tile| tile.file_time_bounds().into())
        .collect();
    file_times.sort_by_key(|time| (time.start(), time.end()));
    file_times.dedup();

    let rows = tx
        .query(
            indoc! {r#"
                SELECT DISTINCT
                    dt.time_steps
                FROM
                    dataset_md_tiles dt JOIN
                    unnest($2::"TimeInterval"[]) as nt
                    ON (time_interval_intersects(dt.time, nt))
                WHERE
                    dataset_id = $1;
            "#},
            &[&dataset, &file_times],
        )
        .await?;

    let times: Vec<Vec<TimeInterval>> = rows
        .iter()
        .map(|row| row.get(0))
        .chain(
            tiles
                .iter()
                .map(|tile| tile.time_steps.iter().map(|&step| step.into()).collect()),
        )
        .collect();

    md_time_steps_union(&times).map_err(|(first, second)| Error::MdTileTimeConflict {
        first: first.into(),
        second: second.into(),
    })?;

    Ok(())
}

/// Rejects a batch if one of its rows overlaps another row of the same band and `z_index` in
/// space and time, as neither would win there. Runs after the insert, so that it also compares
/// the rows of the batch with each other.
async fn validate_md_z_index(
    tx: &Transaction<'_>,
    dataset: DatasetId,
    tiles: &[AddDatasetMdTile],
) -> Result<()> {
    let batch = tiles
        .iter()
        .map(|tile| tile.params.file_path.to_string_lossy().to_string())
        .collect::<Vec<_>>();
    let conflicts = tx
        .query(
            indoc! {"
                SELECT DISTINCT
                    (b.gdal_params).file_path
                FROM
                    dataset_md_tiles a JOIN dataset_md_tiles b
                    ON (a.dataset_id = b.dataset_id AND
                        a.band = b.band AND
                        a.z_index = b.z_index AND
                        a.id != b.id AND
                        TIME_INTERVAL_INTERSECTS(a.time, b.time) AND
                        SPATIAL_PARTITION2D_INTERSECTS(a.bbox, b.bbox))
                WHERE
                    b.dataset_id = $1 AND
                    (b.gdal_params).file_path = ANY($2);
            "},
            &[&dataset, &batch],
        )
        .await?;

    if !conflicts.is_empty() {
        return Err(Error::DatasetTileZIndexConflict {
            files: conflicts.iter().map(|row| row.get(0)).collect(),
        });
    }

    Ok(())
}

async fn batch_insert_md_tiles(
    tx: &Transaction<'_>,
    dataset: DatasetId,
    tiles: &[AddDatasetMdTile],
) -> Result<()> {
    let tile_entries = tiles
        .iter()
        .map(|tile| MdTileEntry {
            id: DatasetMdTileId::new(),
            dataset_id: dataset,
            time: tile.file_time_bounds(),
            bbox: tile.spatial_partition,
            band: tile.band,
            z_index: tile.z_index,
            array_name: tile.array_name.clone(),
            array_group: tile.array_group.clone(),
            time_steps: tile.time_steps.clone(),
            gdal_params: tile.params.clone().into(),
        })
        .collect::<Vec<_>>();

    tx.execute(
        indoc! {r#"
            INSERT INTO dataset_md_tiles (
                id, dataset_id, time, bbox, band, z_index,
                array_name, array_group, time_steps, gdal_params
            )
                SELECT * FROM unnest($1::"MdTileEntry"[]);
        "#},
        &[&tile_entries],
    )
    .await?;

    Ok(())
}

/// The grid an MD dataset is shown with: its stored grid is raw, so it is presented here.
fn presented_raster_descriptor(
    raw: RasterResultDescriptor,
    presentation: MdPresentation,
) -> RasterResultDescriptor {
    RasterResultDescriptor {
        spatial_grid: raw.spatial_grid.map(|g| presentation.presented_grid(g)),
        ..raw
    }
}

/// [`presented_raster_descriptor`] for the typed descriptor a dataset row carries. `md_presentation`
/// is the row's MD `presentation`, `None` for any other dataset, which is shown as stored.
fn presented_descriptor(
    raw: TypedResultDescriptor,
    md_presentation: Option<MdPresentation>,
) -> TypedResultDescriptor {
    match (raw, md_presentation) {
        (TypedResultDescriptor::Raster(raster), Some(presentation)) => {
            TypedResultDescriptor::Raster(presented_raster_descriptor(raster, presentation))
        }
        (other, _) => other,
    }
}

async fn validate_time(
    tx: &Transaction<'_>,
    dataset: DatasetId,
    tiles: &[AddDatasetTile],
) -> Result<()> {
    // validate the time of the tiles
    let time_dim = resolve_time_dim(dataset, tx).await?;

    match time_dim {
        TimeDimension::Regular(regular_time_dimension) => {
            // check all tiles if they fit to time step
            let invalid_tiles = tiles
                .iter()
                .filter(|tile| !regular_time_dimension.valid_interval(tile.time.into()))
                .collect::<Vec<_>>();

            if !invalid_tiles.is_empty() {
                return Err(Error::DatasetTileRegularTimeConflict {
                    times: invalid_tiles.iter().map(|tile| tile.time).collect(),
                    time_dim: regular_time_dimension,
                });
            }
        }
        TimeDimension::Irregular => {
            // check if any tile conflicts with time of existing tiles. there must be no overlaps.
            let times = tiles.iter().map(|tile| tile.time).collect::<Vec<_>>();

            let incompatible_times = tx
                .query(
                    r#"
                SELECT DISTINCT
                    dt.time,
                    nt
                FROM
                    dataset_tiles dt JOIN
                    unnest($2::"TimeInterval"[]) as nt
                    ON (time_interval_intersects(dt.time, nt))
                WHERE
                    dataset_id = $1 AND (
                        (dt.time).start != (nt).start OR
                        (dt.time)."end" != (nt)."end"
                    );
                "#,
                    &[&dataset, &times],
                )
                .await?;

            if !incompatible_times.is_empty() {
                return Err(Error::DatasetTileTimeConflict {
                    existing_times: incompatible_times.iter().map(|row| row.get(0)).collect(),
                    times: incompatible_times.iter().map(|row| row.get(1)).collect(),
                });
            }
        }
    }

    Ok(())
}

async fn validate_z_index(
    tx: &Transaction<'_>,
    dataset: DatasetId,
    tiles: &[AddDatasetTile],
) -> Result<()> {
    // check, on spatial overlap, if the z-index is different than existing tiles for the same time step and band)
    let tile_keys = tiles
        .iter()
        .map(|tile| TileKey {
            time: tile.time,
            bbox: tile.spatial_partition,
            band: tile.band,
            z_index: tile.z_index,
        })
        .collect::<Vec<_>>();
    let incompatible_z_index = tx
        .query(
            r#"
                SELECT DISTINCT
                    (gdal_params).file_path
                FROM
                    dataset_tiles dt, unnest($2::"TileKey"[]) as tk
                WHERE
                    dataset_id = $1 AND 
                    dt.time = tk.time AND
                    SPATIAL_PARTITION2D_INTERSECTS(dt.bbox, tk.bbox) AND
                    dt.band = tk.band AND
                    dt.z_index = tk.z_index
                ;
                "#,
            &[&dataset, &tile_keys],
        )
        .await?;

    if !incompatible_z_index.is_empty() {
        return Err(Error::DatasetTileZIndexConflict {
            files: incompatible_z_index.iter().map(|row| row.get(0)).collect(),
        });
    }

    Ok(())
}

async fn batch_insert_tiles(
    tx: &Transaction<'_>,
    dataset: DatasetId,
    tiles: &[AddDatasetTile],
) -> Result<()> {
    // batch insert using array unnesting
    let tile_entries = tiles
        .iter()
        .map(|tile| TileEntry {
            id: DatasetTileId::new(),
            dataset_id: dataset,
            time: tile.time,
            bbox: tile.spatial_partition,
            band: tile.band,
            z_index: tile.z_index,
            gdal_params: tile.params.clone().into(),
        })
        .collect::<Vec<_>>();

    tx.execute(
        r#"
            INSERT INTO dataset_tiles (id, dataset_id, time, bbox, band, z_index, gdal_params)
                SELECT * FROM unnest($1::"TileEntry"[]);
            "#,
        &[&tile_entries],
    )
    .await?;

    Ok(())
}

fn extend_time_bounds(time_bounds: Option<TimeInterval>, tile_time: TimeInterval) -> TimeInterval {
    match time_bounds {
        Some(time_bounds) => time_bounds.extend(&tile_time),
        None => tile_time,
    }
}

fn extend_spatial_bounds(
    dataset_grid: SpatialGridDefinition,
    tile_partition: SpatialPartition2D,
) -> SpatialGridDefinition {
    let tile_grid = dataset_grid.spatial_bounds_to_compatible_spatial_grid(tile_partition.into());

    SpatialGridDefinition::new(
        dataset_grid.geo_transform(),
        dataset_grid
            .grid_bounds()
            .extended(&tile_grid.grid_bounds()),
    )
}

/// Grows the dataset's spatial and temporal extents to cover the newly added files.
///
/// The spatial bounds come from each tile's raw footprint, not from the file's geo transform.
/// `meta_path` is the meta data composite
/// attribute whose result descriptor is mirrored, e.g. `gdal_multi_band` or
/// `gdal_md_meta_data`.
async fn update_dataset_extents(
    tx: &Transaction<'_>,
    dataset: DatasetId,
    extents: impl Iterator<Item = (SpatialPartition2D, TimeInterval)>,
    meta_path: &str,
) -> Result<()> {
    let row = tx
        .query_one(
            r#"
            SELECT
                (result_descriptor).raster.spatial_grid.spatial_grid,
                (result_descriptor).raster."time".bounds
            FROM
                datasets
            WHERE
                id = $1;
            "#,
            &[&dataset],
        )
        .await?;

    let (mut dataset_grid, mut time_bounds): (SpatialGridDefinition, Option<TimeInterval>) =
        (row.get(0), row.get(1));

    for (spatial_partition, file_time) in extents {
        dataset_grid = extend_spatial_bounds(dataset_grid, spatial_partition);
        time_bounds = Some(extend_time_bounds(time_bounds, file_time));
    }

    let sql = formatdoc! {r#"
        UPDATE datasets
        SET
            result_descriptor.raster.spatial_grid.spatial_grid = $2,
            result_descriptor.raster."time".bounds = $3,
            meta_data.{meta_path}.result_descriptor.spatial_grid.spatial_grid = $2,
            meta_data.{meta_path}.result_descriptor."time".bounds = $3
        WHERE id = $1;
    "#};
    tx.execute(&sql, &[&dataset, &dataset_grid, &time_bounds])
        .await?;

    Ok(())
}

#[async_trait]
impl<Tls> UploadDb for PostgresDb<Tls>
where
    Tls: MakeTlsConnect<Socket> + Clone + Send + Sync + 'static + std::fmt::Debug,
    <Tls as MakeTlsConnect<Socket>>::Stream: Send + Sync,
    <Tls as MakeTlsConnect<Socket>>::TlsConnect: Send,
    <<Tls as MakeTlsConnect<Socket>>::TlsConnect as TlsConnect<Socket>>::Future: Send,
{
    async fn load_upload(&self, upload: UploadId) -> Result<Upload> {
        let conn = self.conn_pool.get().await?;

        let stmt = conn
            .prepare(
                "
            SELECT u.id, u.files 
            FROM uploads u JOIN user_uploads uu ON(u.id = uu.upload_id)
            WHERE u.id = $1 AND uu.user_id = $2",
            )
            .await?;

        let row = conn
            .query_opt(&stmt, &[&upload, &self.session.user.id])
            .await?
            .ok_or(Error::UnknownUploadId)?;

        Ok(Upload {
            id: row.get(0),
            files: row
                .get::<_, Vec<FileUpload>>(1)
                .into_iter()
                .map(Into::into)
                .collect(),
        })
    }

    async fn create_upload(&self, upload: Upload) -> Result<()> {
        let mut conn = self.conn_pool.get().await?;
        let tx = conn.build_transaction().start().await?;

        let stmt = tx
            .prepare("INSERT INTO uploads (id, files) VALUES ($1, $2)")
            .await?;

        tx.execute(
            &stmt,
            &[
                &upload.id,
                &upload
                    .files
                    .iter()
                    .map(FileUpload::from)
                    .collect::<Vec<_>>(),
            ],
        )
        .await?;

        let stmt = tx
            .prepare("INSERT INTO user_uploads (user_id, upload_id) VALUES ($1, $2)")
            .await?;

        tx.execute(&stmt, &[&self.session.user.id, &upload.id])
            .await?;

        tx.commit().await?;

        Ok(())
    }
}

#[cfg(test)]
mod tests {
    #[test]
    fn it_keeps_the_kind_of_a_permission_error_below_the_meta_data_error() {
        use geoengine_error::{ClassifiedError, ErrorKind};

        // as `meta_data` boxes a failed `has_permission_in_tx`
        let permission_error: Result<bool, crate::permissions::PermissionDbError> =
            Err(crate::permissions::PermissionDbError::MustBeAdmin);
        let error = permission_error
            .map_err(|e| geoengine_operators::error::Error::MetaData {
                source: geoengine_error::ClassifiedBox::boxed(e),
            })
            .unwrap_err();

        assert_eq!(error.kind(), ErrorKind::PermissionDenied);
        assert!(error.classified_source().is_some());
    }

    use std::path::PathBuf;

    use super::*;
    use crate::{
        contexts::{ApplicationContext, PostgresContext, SessionContext},
        ge_context,
        permissions::PermissionDb,
        users::{UserAuth, UserSession},
    };
    use geoengine_datatypes::{
        collections::VectorDataType,
        primitives::{FeatureDataType, Measurement},
        spatial_reference::SpatialReference,
    };
    use geoengine_operators::{
        engine::{StaticMetaData, VectorColumnInfo},
        source::{
            CsvHeader, FormatSpecifics, OgrSourceColumnSpec, OgrSourceDatasetTimeType,
            OgrSourceDurationSpec, OgrSourceErrorSpec, OgrSourceTimeFormat,
        },
    };
    use tokio_postgres::NoTls;

    fn interval(start: i64, end: i64) -> TimeInterval {
        TimeInterval::new_unchecked(
            TimeInstance::from_millis_unchecked(start),
            TimeInstance::from_millis_unchecked(end),
        )
    }

    /// Two rows that share a time step (spatial pieces of one image, or two files with
    /// overlapping ranges) must contribute one step, not N. Left as N, every file but the first
    /// realigns onto one index and the rest of the axis becomes empty tiles.
    #[test]
    fn it_collapses_shared_time_steps_in_the_md_time_axis() {
        let mosaic = vec![vec![interval(0, 1)], vec![interval(0, 1)]];
        assert_eq!(
            md_time_axis(&mosaic, interval(0, 1)).unwrap().len(),
            1,
            "two pieces of one time step give one step"
        );

        // overlapping ranges: A covers 0..3, B covers 2..5, so 2..3 is stored twice
        let overlap = vec![
            vec![interval(0, 1), interval(1, 2), interval(2, 3)],
            vec![interval(2, 3), interval(3, 4), interval(4, 5)],
        ];
        let axis = md_time_axis(&overlap, interval(0, 5)).unwrap();
        assert_eq!(axis.len(), 5);
        assert_eq!(axis[2], interval(2, 3));

        // the case `dedup` alone cannot fix: two spatial pieces that share *all* their steps.
        // Concatenated this is 0,1,2,0,1,2, and no two neighbours are equal, so the axis used
        // to hold six steps and both files realigned onto z 0..2
        let mosaic = vec![
            vec![interval(0, 1), interval(1, 2), interval(2, 3)],
            vec![interval(0, 1), interval(1, 2), interval(2, 3)],
        ];
        let axis = md_time_axis(&mosaic, interval(0, 3)).unwrap();
        assert_eq!(axis.len(), 3, "shared multi-slice ranges give one copy");
        assert!(
            axis.windows(2).all(|w| w[0].start() < w[1].start()),
            "the axis must be monotonic for `partition_point` to realign the files"
        );

        // overlapping and shifted: A covers 0..3, B covers 1..4
        let shifted = vec![
            vec![interval(0, 1), interval(1, 2), interval(2, 3)],
            vec![interval(1, 2), interval(2, 3), interval(3, 4)],
        ];
        let axis = md_time_axis(&shifted, interval(0, 4)).unwrap();
        assert_eq!(
            axis.iter().map(|iv| iv.start().inner()).collect::<Vec<_>>(),
            vec![0, 1, 2, 3]
        );
    }

    /// Steps that overlap without being equal, e.g. a band with two-day and one with daily steps,
    /// have no shared axis to place their files on.
    #[test]
    fn it_rejects_overlapping_unequal_md_time_steps() {
        let bands = vec![
            vec![interval(0, 2), interval(2, 4)],
            vec![interval(0, 1), interval(1, 2), interval(2, 3)],
        ];
        assert!(md_time_axis(&bands, interval(0, 4)).is_err());
    }

    #[test]
    fn it_initializes_missing_dataset_time_bounds_from_the_first_tile() {
        let tile_time = TimeInterval::new_unchecked(
            TimeInstance::from_millis_unchecked(1_000),
            TimeInstance::from_millis_unchecked(2_000),
        );

        assert_eq!(extend_time_bounds(None, tile_time), tile_time);
    }

    #[test]
    fn dataset_grid_takes_precedence_when_extending_spatial_bounds() {
        use geoengine_datatypes::{
            primitives::SpatialPartition2D as DatatypeSpatialPartition2D,
            raster::{GeoTransform, GridBoundingBox2D, SpatialGridDefinition},
        };

        let dataset_grid = SpatialGridDefinition::new(
            GeoTransform::new_with_coordinate_x_y_unchecked(0., 10., 0., -10.),
            GridBoundingBox2D::new_unchecked([0, 0], [9, 9]),
        );
        let original_partition = dataset_grid.spatial_partition();
        let tile_partition =
            DatatypeSpatialPartition2D::new_unchecked((-15., 25.).into(), (105., -115.).into());

        let extended = extend_spatial_bounds(dataset_grid, tile_partition.into());

        assert_eq!(extended.geo_transform(), dataset_grid.geo_transform());
        assert!(extended.spatial_partition().contains(&original_partition));
        assert!(extended.spatial_partition().contains(&tile_partition));
    }

    #[ge_context::test]
    async fn it_autocompletes_datasets(app_ctx: PostgresContext<NoTls>) {
        let session_a = app_ctx.create_anonymous_session().await.unwrap();
        let session_b = app_ctx.create_anonymous_session().await.unwrap();

        let db_a = app_ctx.session_context(session_a.clone()).db();
        let db_b = app_ctx.session_context(session_b.clone()).db();

        add_single_dataset(&db_a, &session_a).await;

        assert_eq!(
            db_a.dataset_autocomplete_search(None, "Ogr".to_owned(), 10, 0)
                .await
                .unwrap(),
            vec!["Ogr Test"]
        );
        assert_eq!(
            db_a.dataset_autocomplete_search(
                Some(vec!["upload".to_string()]),
                "Ogr".to_owned(),
                10,
                0
            )
            .await
            .unwrap(),
            vec!["Ogr Test"]
        );

        // check that other user B cannot access datasets of user A

        assert_eq!(
            db_b.dataset_autocomplete_search(None, "Ogr".to_owned(), 10, 0)
                .await
                .unwrap(),
            [] as [String; 0]
        );
        assert_eq!(
            db_b.dataset_autocomplete_search(
                Some(vec!["upload".to_string()]),
                "Ogr".to_owned(),
                10,
                0
            )
            .await
            .unwrap(),
            [] as [String; 0]
        );
    }

    #[ge_context::test]
    async fn it_loads_own_datasets(app_ctx: PostgresContext<NoTls>) {
        let session_a = app_ctx.create_anonymous_session().await.unwrap();

        let db_a = app_ctx.session_context(session_a.clone()).db();

        let DatasetIdAndName {
            id: dataset_id,
            name: _,
        } = add_single_dataset(&db_a, &session_a).await;

        // we are already owner, but we give the permission again to test the permission check
        db_a.add_permission(session_a.user.id.into(), dataset_id, Permission::Read)
            .await
            .unwrap();

        db_a.load_loading_info(&dataset_id).await.unwrap();
        let _: Box<dyn MetaData<OgrSourceDataset, VectorResultDescriptor, VectorQueryRectangle>> =
            db_a.meta_data(&DataId::from(dataset_id)).await.unwrap();
    }

    /// Only MD grids are stored raw: a south-up classic grid is shown as it is stored.
    #[ge_context::test]
    async fn it_shows_a_south_up_classic_dataset_as_stored(app_ctx: PostgresContext<NoTls>) {
        let session = app_ctx.create_anonymous_session().await.unwrap();
        let db = app_ctx.session_context(session).db();
        let south_up = geoengine_datatypes::raster::GeoTransform::new_unchecked(
            (-180.0, -90.0).into(),
            1.0,
            1.0,
        );
        let result_descriptor = RasterResultDescriptor::new(
            geoengine_datatypes::raster::RasterDataType::U8,
            SpatialReference::epsg_4326().into(),
            geoengine_operators::engine::TimeDescriptor::new_irregular(None),
            geoengine_operators::engine::SpatialGridDescriptor::source_from_parts(
                south_up,
                geoengine_datatypes::raster::GridBoundingBox2D::new_unchecked([0, 0], [179, 359]),
            ),
            geoengine_operators::engine::RasterBandDescriptors::new_single_band(),
        );
        let id = db
            .add_dataset(
                AddDataset {
                    name: None,
                    display_name: "south up".to_owned(),
                    description: String::new(),
                    source_operator: "MultiBandGdalSource".to_owned(),
                    symbology: None,
                    provenance: None,
                    tags: None,
                },
                MetaDataDefinition::GdalMultiBand(geoengine_operators::source::GdalMultiBand {
                    result_descriptor,
                    cache_ttl: None,
                }),
                None,
            )
            .await
            .unwrap()
            .id;

        let TypedResultDescriptor::Raster(raster) =
            db.load_dataset(&id).await.unwrap().result_descriptor
        else {
            panic!("the dataset is a raster");
        };
        assert_eq!(raster.spatial_grid.geo_transform(), south_up);
    }

    #[ge_context::test]
    async fn it_answers_a_rename_to_a_name_in_use_with_a_conflict(app_ctx: PostgresContext<NoTls>) {
        use geoengine_error::{ClassifiedError, ErrorKind};

        let session = app_ctx.create_anonymous_session().await.unwrap();
        let db = app_ctx.session_context(session.clone()).db();

        let rename = |name: DatasetName| UpdateDataset {
            name,
            display_name: "Ogr Test".to_owned(),
            description: "desc".to_owned(),
            tags: vec![],
        };

        let first = add_single_dataset(&db, &session).await;
        let name_in_use = DatasetName::new(Some(session.user.id.to_string()), "renamed");
        db.update_dataset(first.id, rename(name_in_use.clone()))
            .await
            .unwrap();

        let second = add_single_dataset(&db, &session).await;
        let error = db
            .update_dataset(second.id, rename(name_in_use.clone()))
            .await
            .unwrap_err();

        assert!(
            matches!(&error, Error::DatasetNameAlreadyExists { dataset_name } if *dataset_name == name_in_use.to_string()),
            "{error:?}"
        );
        assert_eq!(error.kind(), ErrorKind::Conflict);
    }

    #[ge_context::test]
    async fn it_does_not_rename_a_dataset_into_the_namespace_of_another_user(
        app_ctx: PostgresContext<NoTls>,
    ) {
        let session_a = app_ctx.create_anonymous_session().await.unwrap();
        let session_b = app_ctx.create_anonymous_session().await.unwrap();
        let db_a = app_ctx.session_context(session_a.clone()).db();
        let db_b = app_ctx.session_context(session_b.clone()).db();

        let dataset_a = add_single_dataset(&db_a, &session_a).await;
        let dataset_b = add_single_dataset(&db_b, &session_b).await;

        let error = db_a
            .update_dataset(
                dataset_a.id,
                UpdateDataset {
                    name: dataset_b.name,
                    display_name: "Ogr Test".to_owned(),
                    description: "desc".to_owned(),
                    tags: vec![],
                },
            )
            .await
            .unwrap_err();

        assert!(
            matches!(error, Error::InvalidDatasetIdNamespace),
            "{error:?}"
        );
    }

    async fn add_single_dataset(db: &PostgresDb<NoTls>, session: &UserSession) -> DatasetIdAndName {
        let loading_info = OgrSourceDataset {
            file_name: PathBuf::from("test.csv"),
            layer_name: "test.csv".to_owned(),
            data_type: Some(VectorDataType::MultiPoint),
            time: OgrSourceDatasetTimeType::Start {
                start_field: "start".to_owned(),
                start_format: OgrSourceTimeFormat::Auto,
                duration: OgrSourceDurationSpec::Zero,
            },
            default_geometry: None,
            columns: Some(OgrSourceColumnSpec {
                format_specifics: Some(FormatSpecifics::Csv {
                    header: CsvHeader::Auto,
                }),
                x: "x".to_owned(),
                y: None,
                int: vec![],
                float: vec![],
                text: vec![],
                bool: vec![],
                datetime: vec![],
                rename: None,
            }),
            force_ogr_time_filter: false,
            force_ogr_spatial_filter: false,
            on_error: OgrSourceErrorSpec::Ignore,
            sql_query: None,
            attribute_query: None,
            cache_ttl: None,
        };

        let meta_data = MetaDataDefinition::OgrMetaData(StaticMetaData::<
            OgrSourceDataset,
            VectorResultDescriptor,
            VectorQueryRectangle,
        > {
            loading_info: loading_info.clone(),
            result_descriptor: VectorResultDescriptor {
                data_type: VectorDataType::MultiPoint,
                spatial_reference: SpatialReference::epsg_4326().into(),
                columns: [(
                    "foo".to_owned(),
                    VectorColumnInfo {
                        data_type: FeatureDataType::Float,
                        measurement: Measurement::Unitless,
                    },
                )]
                .into_iter()
                .collect(),
                time: None,
                bbox: None,
            },
            phantom: Default::default(),
        });

        let dataset_name = DatasetName::new(Some(session.user.id.to_string()), "my_dataset");

        db.add_dataset(
            AddDataset {
                name: Some(dataset_name.clone()),
                display_name: "Ogr Test".to_owned(),
                description: "desc".to_owned(),
                source_operator: "OgrSource".to_owned(),
                symbology: None,
                provenance: None,
                tags: Some(vec!["upload".to_owned(), "test".to_owned()]),
            },
            meta_data,
            None,
        )
        .await
        .unwrap()
    }
}
