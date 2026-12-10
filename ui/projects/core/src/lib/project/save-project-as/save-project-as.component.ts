import {Component, ChangeDetectionStrategy, inject, signal} from '@angular/core';
import {form, FormField, FormRoot, required} from '@angular/forms/signals';
import {MatButton} from '@angular/material/button';
import {MatFormField, MatInput, MatHint} from '@angular/material/input';
import {geoengineValidators, NotificationService, FxLayoutDirective, FxFlexDirective, GeoEngineError} from '@geoengine/common';
import {PanelHeaderComponent} from '../../panel/panel-header/panel-header.component';
import {ProjectService} from '../project.service';

@Component({
    selector: 'geoengine-save-project-as',
    templateUrl: './save-project-as.component.html',
    styleUrls: ['./save-project-as.component.scss'],
    changeDetection: ChangeDetectionStrategy.OnPush,
    imports: [PanelHeaderComponent, FormRoot, FormField, FxLayoutDirective, MatFormField, FxFlexDirective, MatInput, MatHint, MatButton],
})
export class SaveProjectAsComponent {
    private readonly projectService = inject(ProjectService);
    private readonly notificationService = inject(NotificationService);

    readonly model = signal({name: this.projectService.name() ?? ''});
    readonly form = form(
        this.model,
        (path) => {
            required(path.name);
            geoengineValidators.notOnlyWhitespace2(path.name);
        },
        {submission: {action: async (): Promise<void> => this.save()}},
    );

    readonly created = signal(false);

    /**
     * Save project under new name.
     */
    async save(): Promise<void> {
        const projectName = this.model().name;

        try {
            const project = await this.projectService.cloneProject(projectName);
            this.projectService.setProject(project);
            this.created.set(true);
            this.notificationService.info(`Saved project to »${project.name}« and switched to it`);
        } catch (error) {
            this.notificationService.error(await GeoEngineError.toText(error, 'Could not save the project'));
        }
    }
}
