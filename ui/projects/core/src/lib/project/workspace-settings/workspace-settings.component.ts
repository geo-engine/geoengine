import {Component, ChangeDetectionStrategy, inject} from '@angular/core';
import {toSignal} from '@angular/core/rxjs-interop';
import {MatIconModule} from '@angular/material/icon';
import {MatListModule} from '@angular/material/list';
import {map} from 'rxjs';
import {LayoutService} from '../../layout.service';
import {SidenavHeaderComponent} from '../../sidenav/sidenav-header/sidenav-header.component';
import {IfGuestDirective} from '../../util/directives/if-guest.directive';
import {IfLoggedInDirective} from '../../util/directives/if-logged-in.directive';
import {BasemapSelectorComponent} from '../basemap-selector/basemap-selector.component';
import {ChangeSpatialReferenceComponent} from '../change-spatial-reference/change-spatial-reference.component';
import {LoadProjectComponent} from '../load-project/load-project.component';
import {NewProjectComponent} from '../new-project/new-project.component';
import {NotificationsComponent} from '../notifications/notifications.component';
import {ProjectService} from '../project.service';
import {SaveProjectAsComponent} from '../save-project-as/save-project-as.component';

@Component({
    selector: 'geoengine-workspace-settings',
    templateUrl: './workspace-settings.component.html',
    styleUrls: ['./workspace-settings.component.scss'],
    changeDetection: ChangeDetectionStrategy.OnPush,
    imports: [MatListModule, MatIconModule, SidenavHeaderComponent, IfGuestDirective, IfLoggedInDirective],
})
export class WorkspaceSettingsComponent {
    protected layoutService = inject(LayoutService);
    private readonly projectService = inject(ProjectService);

    readonly projectName = toSignal(this.projectService.getProjectStream().pipe(map((project) => project.name)));

    loadSpatialReferenceDialog(): void {
        this.layoutService.setSidenavContentComponent({component: ChangeSpatialReferenceComponent, keepParent: true});
    }

    loadNewProjectDialog(): void {
        this.layoutService.setSidenavContentComponent({component: NewProjectComponent, keepParent: true});
    }

    loadChangeProjectDialog(): void {
        this.layoutService.setSidenavContentComponent({component: LoadProjectComponent, keepParent: true});
    }

    loadSaveAsDialog(): void {
        this.layoutService.setSidenavContentComponent({component: SaveProjectAsComponent, keepParent: true});
    }

    loadNotificationsDialog(): void {
        this.layoutService.setSidenavContentComponent({component: NotificationsComponent, keepParent: true});
    }

    loadBasemapDialog(): void {
        this.layoutService.setSidenavContentComponent({component: BasemapSelectorComponent, keepParent: true});
    }
}
