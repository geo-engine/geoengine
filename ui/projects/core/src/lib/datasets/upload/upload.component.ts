import {Component, ChangeDetectionStrategy, effect, inject, signal, untracked, viewChild} from '@angular/core';
import {FormGroup} from '@angular/forms';
import {form, FormField, FormRoot, pattern, required} from '@angular/forms/signals';
import {MatButton} from '@angular/material/button';
import {MatFormField, MatLabel, MatInput, MatPrefix} from '@angular/material/input';
import {MatProgressBar} from '@angular/material/progress-bar';
import {MatStepper, MatStep, MatStepLabel} from '@angular/material/stepper';
import {AddDataset, DatasetDefinition, MetaDataDefinition, TimeGranularity} from '@geoengine/api-client';
import {
    DatasetsService,
    NotificationService,
    OgrDatasetComponent,
    UploadsService,
    UserService,
    timeStepGranularityOptions,
    UUID,
    GeoEngineError,
} from '@geoengine/common';
import {PanelHeaderComponent} from '../../panel/panel-header/panel-header.component';
import {ProjectService} from '../../project/project.service';
import {DatasetService} from '../dataset.service';
import {DragAndDropComponent} from '../drag-and-drop/drag-and-drop.component';

interface NameDescription {
    name: string;
    displayName: string;
    description: string;
}

/** Suggests the name of a dataset from its display name */
export function suggestDatasetName(displayName: string): string {
    return displayName.replace(/[^a-zA-Z0-9_]/g, '_');
}

@Component({
    selector: 'geoengine-upload',
    templateUrl: './upload.component.html',
    styleUrls: ['./upload.component.scss'],
    changeDetection: ChangeDetectionStrategy.OnPush,
    imports: [
        PanelHeaderComponent,
        MatStepper,
        MatStep,
        MatStepLabel,
        DragAndDropComponent,
        MatButton,
        MatProgressBar,
        OgrDatasetComponent,
        FormField,
        FormRoot,
        MatFormField,
        MatLabel,
        MatInput,
        MatPrefix,
    ],
})
export class UploadComponent {
    protected datasetsService = inject(DatasetsService);
    protected uploadsService = inject(UploadsService);
    protected notificationService = inject(NotificationService);
    protected projectService = inject(ProjectService);
    protected userService = inject(UserService);
    protected datasetService = inject(DatasetService);

    vectorDataTypes = ['Data', 'MultiPoint', 'MultiLineString', 'MultiPolygon'];
    timeDurationValueTypes = ['infinite', 'value', 'zero'];
    timeTypes = ['None', 'Start', 'Start/End', 'Start/Duration'];
    timeFormats = ['auto', 'unixTimeStamp', 'custom'];
    timestampTypes = ['epochSeconds', 'epochMilliseconds'];
    errorHandlings = ['ignore', 'abort'];
    readonly timeGranularityOptions: Array<TimeGranularity> = timeStepGranularityOptions;

    readonly stepper = viewChild.required(MatStepper);
    readonly ogrDatasetComponent = viewChild.required(OgrDatasetComponent);

    /** The progress of the upload in percent, `undefined` before the upload */
    readonly progress = signal<number | undefined>(undefined);

    readonly uploadId = signal<UUID | undefined>(undefined);
    datasetName?: UUID;
    readonly selectedFiles = signal<Array<File>>([]);

    readonly userNamePrefix = signal('_');

    readonly nameDescription = signal<NameDescription>({name: '', displayName: '', description: ''});
    readonly nameDescriptionForm = form(
        this.nameDescription,
        (path) => {
            required(path.name);
            pattern(path.name, /^[a-zA-Z0-9_]+$/);
            required(path.displayName);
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
        void this.userService.waitForSession().then((session) => {
            if (!session.user) return;

            this.userNamePrefix.set(session.user.id);
        });

        // suggest a name from the display name until the user changes the name
        effect(() => {
            const displayName = this.nameDescriptionForm.displayName().value();
            untracked(() => {
                const name = this.nameDescriptionForm.name();
                if (name.dirty()) return;
                name.value.set(suggestDatasetName(displayName));
            });
        });
    }

    async upload(): Promise<void> {
        const files = this.selectedFiles();
        if (!files.length) {
            return;
        }

        this.progress.set(0);
        try {
            const {id} = await this.uploadsService.upload(files, ({loaded, total}) =>
                this.progress.set(Math.round((100 * loaded) / total)),
            );
            this.uploadId.set(id);
            const stepper = this.stepper();
            if (stepper.selected) {
                stepper.selected.completed = true;
                stepper.selected.editable = false;
            }
            stepper.next();
        } catch (error) {
            this.progress.set(undefined);
            this.notificationService.error('File upload failed: ' + (await GeoEngineError.toText(error, 'Unknown error')));
        }
    }

    async addToMap(): Promise<void> {
        if (!this.datasetName) {
            return;
        }

        try {
            const dataset = await this.datasetService.getDataset(this.datasetName);
            await this.datasetService.addDatasetToMap(dataset);
        } catch (error) {
            this.notificationService.error(await GeoEngineError.toText(error, 'Could not add the dataset to the map'));
        }
    }

    async submitCreate(): Promise<void> {
        const uploadId = this.uploadId();
        if (!uploadId) {
            return;
        }

        const formDataset = this.nameDescription();

        const metaData: MetaDataDefinition = this.ogrDatasetComponent().getMetaData();

        const addData: AddDataset = {
            name: this.userNamePrefix() + ':' + formDataset.name,
            displayName: formDataset.displayName,
            description: formDataset.description,
            sourceOperator: 'OgrSource',
        };

        const definition: DatasetDefinition = {
            properties: addData,
            metaData,
        };

        try {
            const datasetName = await this.datasetsService.createDataset(
                {
                    upload: uploadId,
                },
                definition,
            );

            this.datasetName = datasetName;
            const stepper = this.stepper();
            if (stepper.selected) {
                stepper.selected.completed = true;
                stepper.selected.editable = false;
            }
            const prevStep = stepper.steps.get(stepper.selectedIndex - 1);
            if (prevStep) {
                prevStep.completed = true;
                prevStep.editable = false;
            }

            stepper.next();
        } catch (error) {
            this.notificationService.error('Create dataset failed: ' + (await GeoEngineError.toText(error, 'Unknown error')));
        }
    }

    get formMetaData(): FormGroup {
        const ogrDatasetComponent = this.ogrDatasetComponent();
        if (!ogrDatasetComponent) {
            return new FormGroup({});
        }
        return ogrDatasetComponent.formMetaData;
    }
}
