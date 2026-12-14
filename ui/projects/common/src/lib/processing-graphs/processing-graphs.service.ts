import {Injectable, inject} from '@angular/core';
import {
    GetProcessingGraphFootprintsHandlerRequest,
    ProcessingGraph,
    ProcessingGraphsApi,
    ProvenanceEntry,
    RasterFootprints,
    TypedResultDescriptor,
} from '@geoengine/api-client';
import {UUID} from '../datasets/dataset.model';
import {UserService} from '../user/user.service';

@Injectable({
    providedIn: 'root',
})
export class ProcessingGraphsService {
    private sessionService = inject(UserService);

    async getProcessingGraph(id: UUID): Promise<ProcessingGraph> {
        const processingGraphsApi = await this.sessionService.api(ProcessingGraphsApi);

        return processingGraphsApi.loadProcessingGraphHandler({
            id,
        });
    }

    async getMetadata(id: UUID): Promise<TypedResultDescriptor> {
        const processingGraphsApi = await this.sessionService.api(ProcessingGraphsApi);

        return processingGraphsApi.getProcessingGraphMetadataHandler({
            id,
        });
    }

    async getFootprints(
        id: UUID,
        query: Omit<GetProcessingGraphFootprintsHandlerRequest, 'id'>,
        signal?: AbortSignal,
    ): Promise<RasterFootprints> {
        const processingGraphsApi = await this.sessionService.api(ProcessingGraphsApi);

        return processingGraphsApi.getProcessingGraphFootprintsHandler({id, ...query}, {signal});
    }

    async getProvenance(id: UUID): Promise<Array<ProvenanceEntry>> {
        const processingGraphsApi = await this.sessionService.api(ProcessingGraphsApi);

        return processingGraphsApi.getProcessingGraphProvenanceHandler({
            id,
        });
    }

    /**
     * Downloads a ZIP archive of the processing graph, its provenance and the output metadata.
     * Returns the archive together with the response headers, e.g., to derive the filename.
     */
    async getMetadataZip(id: UUID): Promise<{blob: Blob; headers: Headers}> {
        const processingGraphsApi = await this.sessionService.api(ProcessingGraphsApi);

        const response = await processingGraphsApi.getProcessingGraphAllMetadataZipHandlerRaw({
            id,
        });

        return {blob: await response.value(), headers: response.raw.headers};
    }

    async registerProcessingGraph(processingGraph: ProcessingGraph): Promise<UUID> {
        const processingGraphsApi = await this.sessionService.api(ProcessingGraphsApi);

        return processingGraphsApi
            .registerProcessingGraphHandler({
                processingGraph,
            })
            .then((response) => response.id);
    }
}
