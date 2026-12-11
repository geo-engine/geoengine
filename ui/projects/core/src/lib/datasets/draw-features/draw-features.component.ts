import {ChangeDetectionStrategy, Component, OnDestroy, afterNextRender, inject, signal} from '@angular/core';
import {disabled, form, FormField, FormRoot, required} from '@angular/forms/signals';
import {MatOption} from '@angular/material/autocomplete';
import {MatButton} from '@angular/material/button';
import {MatCard, MatCardHeader, MatCardTitle, MatCardContent} from '@angular/material/card';
import {MatFormField, MatInput} from '@angular/material/input';
import {MatProgressSpinner} from '@angular/material/progress-spinner';
import {MatSelect} from '@angular/material/select';
import OlFormatGeoJson from 'ol/format/GeoJSON';
import {Type as OlGeometryType} from 'ol/geom/Geometry';
import {DatasetsService, NotificationService, ResultType, ResultTypes, UploadsService, GeoEngineError} from '@geoengine/common';
import {DialogHelpComponent} from '../../dialogs/dialog-help/dialog-help.component';
import {MapService} from '../../map/map.service';
import {PanelHeaderComponent} from '../../panel/panel-header/panel-header.component';
import {ProjectService} from '../../project/project.service';
import {WGS_84} from '../../spatial-references/spatial-reference.service';
import {DatasetService} from '../dataset.service';

/** The file name of the drawn features in the upload */
const DRAWN_FEATURES_FILE = 'draw.json';

/**
 * The feature draw component. Together with the MapService it allows to add new features by drawing them on the map.
 */
@Component({
    selector: 'geoengine-draw-features',
    templateUrl: './draw-features.component.html',
    styleUrls: ['./draw-features.component.scss'],
    changeDetection: ChangeDetectionStrategy.OnPush,
    imports: [
        PanelHeaderComponent,
        DialogHelpComponent,
        MatCard,
        MatCardHeader,
        MatCardTitle,
        MatCardContent,
        MatFormField,
        MatSelect,
        MatOption,
        MatButton,
        FormField,
        FormRoot,
        MatInput,
        MatProgressSpinner,
    ],
})
export class DrawFeaturesComponent implements OnDestroy {
    private projectService = inject(ProjectService);
    private mapService = inject(MapService);
    private datasetService = inject(DatasetService);
    private datasetsService = inject(DatasetsService);
    private uploadsService = inject(UploadsService);
    private notificationService = inject(NotificationService);

    /** Whether the dataset is created, which ends the drawing */
    readonly isFinished = signal(false);

    // the list of supported feature types
    featureTypes = [ResultTypes.POINTS, ResultTypes.POLYGONS];
    // the current feature type
    selectedFeatureType: ResultType = ResultTypes.POINTS;
    // the corresponding open layers geometry type
    olGeometryType: OlGeometryType = 'Point';

    // the open layers feature writer - we use GeoJson
    olFeatureWriter = new OlFormatGeoJson();

    readonly dataset = signal({name: 'Drawn Features', description: ''});
    readonly datasetForm = form(
        this.dataset,
        (path) => {
            required(path.name);
            disabled(path, () => this.isFinished());
        },
        {
            submission: {
                action: async (): Promise<undefined> => {
                    await this.submitCreate();
                    return undefined;
                },
            },
        },
    );

    constructor() {
        // not during change detection: opening the snackbar would change the one that is still shown
        afterNextRender(() => this.startDrawing());
    }

    ngOnDestroy(): void {
        if (!this.isFinished()) {
            this.mapService.endDrawInteraction();
        }
    }

    updateFeatureType(resultType: ResultType): void {
        this.selectedFeatureType = resultType;

        switch (resultType) {
            case ResultTypes.POINTS:
                this.olGeometryType = 'Point';
                break;
            case ResultTypes.POLYGONS:
                this.olGeometryType = 'Polygon';
                break;
            case ResultTypes.LINES:
                this.olGeometryType = 'LineString';
                break;
            default:
                throw new Error('Unexpected result type');
        }

        this.resetDrawing();
    }

    startDrawing(): void {
        this.mapService.startDrawInteraction(this.olGeometryType);
        this.notificationService.info('Start drawing…');
    }

    resetDrawing(): void {
        this.mapService.endDrawInteraction();
        this.mapService.startDrawInteraction(this.olGeometryType);
    }

    startBoxDrawing(): void {
        this.mapService.startBoxDrawInteraction();
        this.notificationService.info('Start Box drawing…');
    }

    private async submitCreate(): Promise<void> {
        const olSource = this.mapService.endDrawInteraction();

        if (!olSource) {
            return;
        }

        const geoJson = this.olFeatureWriter.writeFeaturesObject(olSource.getFeatures(), {
            featureProjection: this.projectService.spatialReference()?.srsString,
            dataProjection: WGS_84.spatialReference.srsString,
        });

        if (geoJson.features.length === 0) {
            this.notificationService.error('Cannot add empty layer to map');
            this.startDrawing();
            return;
        }

        // add `id` attribute to each feature
        for (let i = 0; i < geoJson.features.length; ++i) {
            geoJson.features[i].properties = {id: i + 1};
        }

        const file = new File([JSON.stringify(geoJson)], DRAWN_FEATURES_FILE, {type: 'application/json'});
        const {name, description} = this.dataset();

        try {
            const {id: upload} = await this.uploadsService.upload([file]);
            const datasetName = await this.datasetsService.autoCreateDataset({
                upload,
                datasetName: name,
                datasetDescription: description,
                mainFile: DRAWN_FEATURES_FILE,
            });
            const dataset = await this.datasetService.getDataset(datasetName);
            await this.datasetService.addDatasetToMap(dataset);
            this.isFinished.set(true);
        } catch (error) {
            this.notificationService.error('Create dataset failed: ' + (await GeoEngineError.toText(error, 'Unknown error')));
        }
    }
}
