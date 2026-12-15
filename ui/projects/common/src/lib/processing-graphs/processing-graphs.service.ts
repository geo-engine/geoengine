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
import {Bindings, bindingsToQueryParameters} from './bindings';

@Injectable({
    providedIn: 'root',
})
export class ProcessingGraphsService {
    private sessionService = inject(UserService);

    /**
     * The processing graph. With bindings, it is the bound graph: the values are written into it and the bound
     * parameters are no longer declared, so it can be embedded into another graph.
     */
    async getProcessingGraph(id: UUID, bindings?: Bindings): Promise<ProcessingGraph> {
        const processingGraphsApi = await this.sessionService.api(ProcessingGraphsApi);

        return processingGraphsApi.loadProcessingGraphHandler({
            id,
            bindings: bindingsToQueryParameters(bindings),
        });
    }

    /** The result descriptor of the graph with the bindings, which can differ from the one of its defaults. */
    async getMetadata(id: UUID, bindings?: Bindings): Promise<TypedResultDescriptor> {
        const processingGraphsApi = await this.sessionService.api(ProcessingGraphsApi);

        return processingGraphsApi.getProcessingGraphMetadataHandler({
            id,
            bindings: bindingsToQueryParameters(bindings),
        });
    }

    /** The footprints of the graph; `query.bindings` are values for its parameters. */
    async getFootprints(
        id: UUID,
        query: Omit<GetProcessingGraphFootprintsHandlerRequest, 'id' | 'bindings'> & {bindings?: Bindings},
        signal?: AbortSignal,
    ): Promise<RasterFootprints> {
        const processingGraphsApi = await this.sessionService.api(ProcessingGraphsApi);
        const {bindings, ...footprintsQuery} = query;

        return processingGraphsApi.getProcessingGraphFootprintsHandler(
            {id, ...footprintsQuery, bindings: bindingsToQueryParameters(bindings)},
            {signal},
        );
    }

    async getProvenance(id: UUID, bindings?: Bindings): Promise<Array<ProvenanceEntry>> {
        const processingGraphsApi = await this.sessionService.api(ProcessingGraphsApi);

        return processingGraphsApi.getProcessingGraphProvenanceHandler({
            id,
            bindings: bindingsToQueryParameters(bindings),
        });
    }

    /**
     * Downloads a ZIP archive of the processing graph, its provenance and the output metadata.
     * Returns the archive together with the response headers, e.g., to derive the filename.
     */
    async getMetadataZip(id: UUID, bindings?: Bindings): Promise<{blob: Blob; headers: Headers}> {
        const processingGraphsApi = await this.sessionService.api(ProcessingGraphsApi);

        const response = await processingGraphsApi.getProcessingGraphAllMetadataZipHandlerRaw({
            id,
            bindings: bindingsToQueryParameters(bindings),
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
