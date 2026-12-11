import {Component, ChangeDetectionStrategy, inject, signal} from '@angular/core';
import {form, FormField, FormRoot, required} from '@angular/forms/signals';
import {MatOption} from '@angular/material/autocomplete';
import {MatButton} from '@angular/material/button';
import {MatFormField, MatInput} from '@angular/material/input';
import {MatSelect} from '@angular/material/select';
import {
    NamedSpatialReference,
    NotificationService,
    SpatialReference,
    extentToBboxDict,
    FxLayoutDirective,
    FxFlexDirective,
    GeoEngineError,
} from '@geoengine/common';
import {PanelHeaderComponent} from '../../panel/panel-header/panel-header.component';
import {SpatialReferenceService, WEB_MERCATOR} from '../../spatial-references/spatial-reference.service';
import {ProjectService} from '../project.service';

interface NewProject {
    name: string;
    spatialReference: SpatialReference;
}

@Component({
    selector: 'geoengine-new-project',
    templateUrl: './new-project.component.html',
    styleUrls: ['./new-project.component.scss'],
    changeDetection: ChangeDetectionStrategy.OnPush,
    imports: [
        PanelHeaderComponent,
        FormField,
        FormRoot,
        FxLayoutDirective,
        MatFormField,
        FxFlexDirective,
        MatInput,
        MatSelect,
        MatOption,
        MatButton,
    ],
})
export class NewProjectComponent {
    protected readonly projectService = inject(ProjectService);
    protected readonly notificationService = inject(NotificationService);
    protected readonly spatialReferenceService = inject(SpatialReferenceService);

    readonly spatialReferenceOptions: Array<NamedSpatialReference> = this.spatialReferenceService.getSpatialReferences();

    readonly model = signal<NewProject>({
        name: '',
        spatialReference: this.projectService.spatialReference() ?? WEB_MERCATOR.spatialReference,
    });
    readonly form = form(
        this.model,
        (path) => {
            required(path.name);
            required(path.spatialReference);
        },
        {
            submission: {
                action: async (): Promise<undefined> => {
                    await this.create();
                    return undefined;
                },
            },
        },
    );

    /** Whether the project was created, which replaces the form with a confirmation. */
    readonly isCreated = signal(false);

    /**
     * Create a new project and switch to it.
     */
    private async create(): Promise<void> {
        const {name, spatialReference} = this.model();
        const time = this.projectService.time();
        if (!time) {
            return;
        }

        try {
            const spec = await this.spatialReferenceService.getSpatialReferenceSpecification(spatialReference.srsString);
            const project = await this.projectService.createProject({
                name,
                description: name, // TODO: add description
                spatialReference: spec.spatialReference,
                bounds: extentToBboxDict(spec.extent),
                time,
                timeStepDuration: {durationAmount: 1, durationUnit: 'months'},
            });
            this.projectService.setProject(project);
            this.isCreated.set(true);
            this.notificationService.info(`Created and switched to new project »${project.name}«`);
        } catch (error) {
            this.notificationService.error(await GeoEngineError.toText(error, 'Could not create the project'));
        }
    }
}
