import {signal} from '@angular/core';
import {TestBed} from '@angular/core/testing';
import {beforeEach, describe, expect, it, vi} from 'vitest';
import {ProcessingGraph, ProcessingGraphsApi} from '@geoengine/api-client';
import {UserService} from '../user/user.service';
import {ProcessingGraphsService} from './processing-graphs.service';

const GRAPH = {type: 'Raster', operator: {type: 'GdalSource', params: {data: 'ndvi'}}} as unknown as ProcessingGraph;

describe('ProcessingGraphsService', () => {
    const loadProcessingGraphHandler = vi.fn<ProcessingGraphsApi['loadProcessingGraphHandler']>();
    const sessionToken = signal<string | undefined>('first');
    let service: ProcessingGraphsService;

    beforeEach(() => {
        loadProcessingGraphHandler.mockReset().mockImplementation(() => Promise.resolve(structuredClone(GRAPH)));
        sessionToken.set('first');
        TestBed.configureTestingModule({
            providers: [
                {
                    provide: UserService,
                    useValue: {sessionToken, api: (): Promise<unknown> => Promise.resolve({loadProcessingGraphHandler})},
                },
            ],
        });
        service = TestBed.inject(ProcessingGraphsService);
        TestBed.tick();
    });

    it('loads a graph once for each bindings, since stored graphs do not change', async () => {
        await Promise.all([service.getProcessingGraph('graph'), service.getProcessingGraph('graph', {})]);
        await service.getProcessingGraph('graph', {shift: 1});
        await service.getProcessingGraph('graph', {shift: 1});

        expect(loadProcessingGraphHandler.mock.calls).toEqual([
            [{id: 'graph', bindings: undefined}],
            // eslint-disable-next-line @typescript-eslint/naming-convention -- the query parameter of a binding
            [{id: 'graph', bindings: {'param.shift': '1'}}],
        ]);
    });

    it('gives each caller a copy of its own', async () => {
        const first = await service.getProcessingGraph('graph');
        (first.operator as {params: {data: string}}).params.data = 'changed';

        expect(await service.getProcessingGraph('graph')).toEqual(GRAPH);
    });

    it('loads a graph again after a failure', async () => {
        loadProcessingGraphHandler.mockRejectedValueOnce(new Error('down'));
        await expect(service.getProcessingGraph('graph')).rejects.toThrow('down');

        expect(await service.getProcessingGraph('graph')).toEqual(GRAPH);
        expect(loadProcessingGraphHandler).toHaveBeenCalledTimes(2);
    });

    it('loads the graphs again for another session', async () => {
        await service.getProcessingGraph('graph');
        sessionToken.set('second');
        TestBed.tick();
        await service.getProcessingGraph('graph');

        expect(loadProcessingGraphHandler).toHaveBeenCalledTimes(2);
    });
});
