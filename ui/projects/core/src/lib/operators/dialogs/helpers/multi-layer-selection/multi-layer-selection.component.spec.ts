import {inputBinding, provideZonelessChangeDetection, signal, WritableSignal} from '@angular/core';
import {ComponentFixture, TestBed} from '@angular/core/testing';
import {By} from '@angular/platform-browser';
import {beforeEach, describe, expect, it, vi, type Mock} from 'vitest';
import {
    GeoTransform,
    Layer,
    RasterDataTypes,
    RasterLayer,
    RasterLayerMetadata,
    RasterSymbology,
    SpatialGridDefinition,
    SpatialGridDescriptor,
    Coordinate2D,
    GridBoundingBox2D,
    GridIdx2D,
    ResultType,
    ResultTypes,
    UnitlessMeasurement,
} from '@geoengine/common';
import {MATERIAL_MODULES} from '../../../../core.module';
import {DialogSectionHeadingComponent} from '../../../../dialogs/dialog-section-heading/dialog-section-heading.component';
import {ProjectService} from '../../../../project/project.service';
import {WGS_84} from '../../../../spatial-references/spatial-reference.service';
import {MultiLayerSelectionComponent} from './multi-layer-selection.component';
describe('MultiLayerSelectionComponent', () => {
    let component: MultiLayerSelectionComponent;
    let fixture: ComponentFixture<MultiLayerSelectionComponent>;
    let layersInput: WritableSignal<Array<Layer>>;
    let minLengthInput: WritableSignal<number>;
    let maxLengthInput: WritableSignal<number>;
    let typesInput: WritableSignal<Array<ResultType>>;

    /** Mock Layers **/
    const layer1: Layer = new RasterLayer({
        id: 'layer-1',
        name: 'test-layer1',
        processingGraphId: '1',
        isLegendVisible: true,
        isVisible: true,
        symbology: RasterSymbology.fromRasterSymbologyDict({
            type: 'raster',
            opacity: 1.0,
            rasterColorizer: {
                type: 'singleBand',
                band: 0,
                bandColorizer: {
                    type: 'linearGradient',
                    breakpoints: [
                        {value: 1, color: [0, 0, 0, 255]},
                        {value: 255, color: [255, 255, 255, 255]},
                    ],
                    overColor: [255, 255, 255, 127],
                    underColor: [0, 0, 0, 127],
                    noDataColor: [0, 0, 0, 0],
                },
            },
        }),
    });
    const layer2: Layer = new RasterLayer({
        id: 'layer-2',
        name: 'test-layer2',
        processingGraphId: '2',
        isLegendVisible: true,
        isVisible: true,
        symbology: RasterSymbology.fromRasterSymbologyDict({
            type: 'raster',
            opacity: 1.0,
            rasterColorizer: {
                type: 'singleBand',
                band: 0,
                bandColorizer: {
                    type: 'linearGradient',
                    breakpoints: [
                        {value: 1, color: [0, 0, 0, 255]},
                        {value: 255, color: [255, 255, 255, 255]},
                    ],
                    overColor: [255, 255, 255, 127],
                    underColor: [0, 0, 0, 127],
                    noDataColor: [0, 0, 0, 0],
                },
            },
        }),
    });
    const layer3: Layer = new RasterLayer({
        id: 'layer-3',
        name: 'test-layer3',
        processingGraphId: '3',
        isLegendVisible: true,
        isVisible: true,
        symbology: RasterSymbology.fromRasterSymbologyDict({
            type: 'raster',
            opacity: 1.0,
            rasterColorizer: {
                type: 'singleBand',
                band: 0,
                bandColorizer: {
                    type: 'linearGradient',
                    breakpoints: [
                        {value: 1, color: [0, 0, 0, 255]},
                        {value: 255, color: [255, 255, 255, 255]},
                    ],
                    overColor: [255, 255, 255, 127],
                    underColor: [0, 0, 0, 127],
                    noDataColor: [0, 0, 0, 0],
                },
            },
        }),
    });
    const mockLayers: Array<Layer> = [layer1, layer2, layer3];

    /** Mock project Service **/
    let projectServiceSpy: {
        layers: WritableSignal<Array<Layer>>;
        layerMetadata: Mock;
    };

    beforeEach(async () => {
        projectServiceSpy = {
            layers: signal<Array<Layer>>(mockLayers),
            layerMetadata: vi.fn().mockName('ProjectService.layerMetadata'),
        };

        /** ProjectService returns Mock Layers **/
        projectServiceSpy.layerMetadata.mockResolvedValue(
            new RasterLayerMetadata(
                RasterDataTypes.Byte,
                WGS_84.spatialReference,
                [{name: 'band', measurement: new UnitlessMeasurement().toDict()}],
                new SpatialGridDescriptor(
                    new SpatialGridDefinition(
                        new GeoTransform(new Coordinate2D([0.0, 0.0]), 1.0, -1.0),
                        new GridBoundingBox2D(new GridIdx2D(0, 0), new GridIdx2D(100, 100)),
                    ),
                    'source',
                ),
            ),
        );

        await TestBed.configureTestingModule({
            providers: [provideZonelessChangeDetection(), {provide: ProjectService, useValue: projectServiceSpy}],
            imports: [...MATERIAL_MODULES, MultiLayerSelectionComponent, DialogSectionHeadingComponent],
        }).compileComponents();

        layersInput = signal([]);
        minLengthInput = signal(1);
        maxLengthInput = signal(1);
        typesInput = signal(ResultTypes.ALL_TYPES);

        fixture = TestBed.createComponent(MultiLayerSelectionComponent, {
            bindings: [
                inputBinding('layers', layersInput),
                inputBinding('minLength', minLengthInput),
                inputBinding('maxLength', maxLengthInput),
                inputBinding('types', typesInput),
            ],
        });
        component = fixture.componentInstance;
        fixture.detectChanges();
        await fixture.whenStable();
    });

    /** create app **/
    it('should create the app', () => {
        expect(component).toBeTruthy();
    });

    /** initially no Layers -> 'No Input Available' should be displayed **/
    it('should display "No Input Available", if no Layer is available', () => {
        const html = (fixture.nativeElement as HTMLElement).querySelector('p');
        if (!html) throw new Error('no paragraph element found in DOM');
        expect(component.value()).toEqual([]);
        expect(html.textContent).toEqual('No Input Available');
    });

    /** Adding three layers
     * checking the number of possible layers to select from
     * checking the default layer displayed **/
    it('should display the first of selectedLayers per default, min = max = 1', async () => {
        layersInput.set(mockLayers);
        minLengthInput.set(1);
        maxLengthInput.set(1);

        await fixture.whenStable();

        const layers = layerNamesFromDom(fixture);

        expect(layers.length).toEqual(1);
        expect(component.value().length).toEqual(1);
        expect(layers[0]).toEqual(component.value()[0].name);
    });

    /** checking the layer displayed after changing the selected layer **/
    it('should update the layer displayed to equal selected layer, min = max = 1', async () => {
        layersInput.set(mockLayers);
        minLengthInput.set(1);
        maxLengthInput.set(1);

        await fixture.whenStable();

        for (let i = mockLayers.length; i > 0; i--) {
            component.updateLayer(0, mockLayers[i - 1]);

            await fixture.whenStable();

            const layers = layerNamesFromDom(fixture);

            expect(component.value().length).toEqual(1);
            expect(layers[0]).toEqual(component.value()[0].name);
            expect(layers[0]).toEqual(mockLayers[i - 1].name);
        }
    });

    /** Adding three layers
     * adding two more input fields
     * checking the default layers displayed and the number of possible layers to select **/
    it('should display the selectedLayers per default, max = 3', async () => {
        layersInput.set(mockLayers);
        minLengthInput.set(1);
        maxLengthInput.set(3);

        await fixture.whenStable();

        component.add();
        component.add();

        await fixture.whenStable();

        const layers = layerNamesFromDom(fixture);

        expect(component.value().length).toEqual(3);
        expect(layers.length).toEqual(3);

        for (let i = 0; i < mockLayers.length; i++) {
            expect(layers[i]).toEqual(component.value()[i].name);
        }
    });

    /** checking the layer displayed after changing the selected layer **/
    it('should update the layer displayed to equal selected layer, max = 3', async () => {
        async function testInputs(numLayers: number): Promise<void> {
            for (let j = 0; j < numLayers; j++) {
                await fixture.whenStable();

                const layers = layerNamesFromDom(fixture);

                for (let k = 0; k < numLayers; k++) {
                    expect(layers[k]).toEqual(component.value()[k].name);
                }
            }
        }

        layersInput.set(mockLayers);
        minLengthInput.set(1);
        maxLengthInput.set(3);

        await fixture.whenStable();

        component.add();
        component.add();

        const numLayers = component.value().length;
        expect(numLayers).toEqual(mockLayers.length);
        await testInputs(numLayers);

        for (let i = 0; i < numLayers; i++) {
            component.updateLayer(i, mockLayers[2]);
            await testInputs(numLayers);

            component.updateLayer(i, mockLayers[1]);
            await testInputs(numLayers);

            component.updateLayer(i, mockLayers[0]);
            await testInputs(numLayers);
        }
    });

    it('keeps at most max layers', async () => {
        layersInput.set(mockLayers);
        minLengthInput.set(1);
        maxLengthInput.set(3);
        await fixture.whenStable();

        component.value.set([...mockLayers]);
        maxLengthInput.set(2);
        await fixture.whenStable();

        expect(component.value()).toEqual([layer1, layer2]);
    });

    it('tracks the options without duplicate keys', async () => {
        const consoleWarn = vi.spyOn(console, 'warn');
        const consoleError = vi.spyOn(console, 'error');

        layersInput.set(mockLayers);
        minLengthInput.set(1);
        maxLengthInput.set(3);
        await fixture.whenStable();
        component.add();
        component.add();
        await fixture.whenStable();

        const messages = [...consoleWarn.mock.calls, ...consoleError.mock.calls].map((call) => String(call[0]));
        expect(messages.filter((message) => message.includes('NG0955'))).toEqual([]);
    });
});

function layerNamesFromDom(fixture: ComponentFixture<MultiLayerSelectionComponent>): Array<string> {
    const layers: Array<string> = [];
    const selects = fixture.debugElement.queryAll(By.css('mat-select'));
    for (const select of selects) {
        const element = select.nativeElement as HTMLElement;
        layers.push(element.textContent.trim());
    }
    return layers;
}
