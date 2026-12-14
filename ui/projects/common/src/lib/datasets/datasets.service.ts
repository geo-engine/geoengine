import {Injectable, inject} from '@angular/core';
import {
    AutoCreateDataset,
    DataPath,
    Dataset,
    DatasetDefinition,
    DatasetListing,
    DatasetsApi,
    MetaDataDefinition,
    MetaDataSuggestion,
    OrderBy,
    Provenance,
    SuggestMetaDataHandlerRequest,
    Symbology,
    UpdateDataset,
    Volume,
    VolumeFileLayersResponse,
} from '@geoengine/api-client';
import {UserService} from '../user/user.service';

@Injectable({
    providedIn: 'root',
})
export class DatasetsService {
    private sessionService = inject(UserService);

    async getDataset(name: string): Promise<Dataset> {
        const datasetApi = await this.sessionService.api(DatasetsApi);

        return datasetApi.getDatasetHandler({
            dataset: name,
        });
    }

    async updateDataset(datasetName: string, update: UpdateDataset): Promise<void> {
        const datasetApi = await this.sessionService.api(DatasetsApi);

        return datasetApi.updateDatasetHandler({dataset: datasetName, updateDataset: update});
    }

    async getDatasets(offset = 0, limit = 20, filter?: string): Promise<DatasetListing[]> {
        const datasetApi = await this.sessionService.api(DatasetsApi);

        return datasetApi.listDatasetsHandler({
            order: OrderBy.NameAsc,
            offset,
            limit,
            filter,
        });
    }

    async getLoadingInfo(datasetName: string): Promise<MetaDataDefinition> {
        const datasetApi = await this.sessionService.api(DatasetsApi);

        return datasetApi.getLoadingInfoHandler({
            dataset: datasetName,
        });
    }

    async suggestMetaData(suggest: SuggestMetaDataHandlerRequest): Promise<MetaDataSuggestion> {
        const datasetApi = await this.sessionService.api(DatasetsApi);

        return datasetApi.suggestMetaDataHandler(suggest);
    }

    async updateLoadingInfo(datasetName: string, metaDataDefinition: MetaDataDefinition): Promise<void> {
        const datasetApi = await this.sessionService.api(DatasetsApi);

        return datasetApi.updateLoadingInfoHandler({
            dataset: datasetName,
            metaDataDefinition,
        });
    }

    async updateSymbology(datasetName: string, symbology: Symbology): Promise<void> {
        const datasetApi = await this.sessionService.api(DatasetsApi);

        return datasetApi.updateDatasetSymbologyHandler({
            dataset: datasetName,
            symbology,
        });
    }

    async updateProvenance(datasetName: string, provenances: Array<Provenance>): Promise<void> {
        const datasetApi = await this.sessionService.api(DatasetsApi);

        return datasetApi.updateDatasetProvenanceHandler({
            dataset: datasetName,
            provenances: {
                provenances,
            },
        });
    }

    async deleteDataset(datasetName: string): Promise<void> {
        const datasetApi = await this.sessionService.api(DatasetsApi);

        return datasetApi.deleteDatasetHandler({
            dataset: datasetName,
        });
    }

    async createDataset(dataPath: DataPath, definition: DatasetDefinition): Promise<string> {
        const datasetApi = await this.sessionService.api(DatasetsApi);

        return datasetApi
            .createDatasetHandler({
                createDataset: {
                    dataPath,
                    definition,
                },
            })
            .then((response) => response.datasetName);
    }

    /** Creates a dataset from an upload, detecting the format of the files, and returns the name of the dataset */
    async autoCreateDataset(autoCreateDataset: AutoCreateDataset): Promise<string> {
        const datasetApi = await this.sessionService.api(DatasetsApi);

        const {datasetName} = await datasetApi.autoCreateDatasetHandler({autoCreateDataset});
        return datasetName;
    }

    async getVolumes(): Promise<Volume[]> {
        const datasetApi = await this.sessionService.api(DatasetsApi);

        return datasetApi.listVolumesHandler();
    }

    async getVolumeFileLayers(volumeName: string, fileName: string): Promise<VolumeFileLayersResponse> {
        const uploadsApi = await this.sessionService.api(DatasetsApi);

        return uploadsApi.listVolumeFileLayersHandler({volumeName, fileName});
    }
}
