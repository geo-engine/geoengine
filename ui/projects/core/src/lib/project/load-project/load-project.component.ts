import {Component, ChangeDetectionStrategy, computed, inject, resource, signal} from '@angular/core';
import {form, FormField, FormRoot, required, validate} from '@angular/forms/signals';
import {MatButton} from '@angular/material/button';
import {MatProgressSpinner} from '@angular/material/progress-spinner';
import {MatRadioGroup, MatRadioButton} from '@angular/material/radio';
import {ProjectsApi} from '@geoengine/api-client';
import {NotificationService, UserService, FxLayoutDirective, FxFlexDirective, UUID, GeoEngineError} from '@geoengine/common';
import {PanelHeaderComponent} from '../../panel/panel-header/panel-header.component';
import {ProjectService} from '../project.service';

interface ProjectListing {
    id: UUID;
    name: string;
    description: string;
}

@Component({
    selector: 'geoengine-load-project',
    templateUrl: './load-project.component.html',
    styleUrls: ['./load-project.component.scss'],
    changeDetection: ChangeDetectionStrategy.OnPush,
    imports: [
        PanelHeaderComponent,
        FormRoot,
        FormField,
        FxLayoutDirective,
        MatRadioGroup,
        FxFlexDirective,
        MatRadioButton,
        MatButton,
        MatProgressSpinner,
    ],
})
export class LoadProjectComponent {
    protected readonly projectService = inject(ProjectService);
    protected readonly userService = inject(UserService);
    protected readonly notificationService = inject(NotificationService);

    readonly currentProjectId = computed<UUID>(() => this.projectService.project()?.id ?? '');

    readonly model = signal({projectId: this.currentProjectId()});
    readonly form = form(
        this.model,
        (path) => {
            required(path.projectId);
            validate(path.projectId, (ctx) => (ctx.value() === this.currentProjectId() ? {kind: 'currentProject'} : null));
        },
        {submission: {action: async (): Promise<void> => this.load()}},
    );

    readonly projects = resource({
        loader: async (): Promise<Array<ProjectListing>> => {
            try {
                const projectsApi = await this.userService.api(ProjectsApi);
                const projectListings = await projectsApi.listProjectsHandler({
                    order: 'DateAsc', // TODO: provide options
                    offset: 0,
                    limit: 20, // TODO: paginate
                });
                return projectListings.map(({id, name, description}) => ({id, name, description}));
            } catch (error) {
                this.notificationService.error(await GeoEngineError.toText(error, 'Could not load the projects'));
                return [];
            }
        },
        defaultValue: [],
    });

    async load(): Promise<void> {
        try {
            const project = await this.projectService.loadAndSetProject(this.model().projectId);
            this.notificationService.info(`Switched to project »${project.name}«`);
        } catch (error) {
            this.notificationService.error(await GeoEngineError.toText(error, 'Could not load the project'));
        }
    }
}
