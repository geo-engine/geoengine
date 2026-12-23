import {Component, ChangeDetectionStrategy, computed, inject} from '@angular/core';
import {FormsModule} from '@angular/forms';
import {MatOption} from '@angular/material/autocomplete';
import {MatFormField} from '@angular/material/input';
import {MatSelect} from '@angular/material/select';
import {NamedSpatialReference, SpatialReference} from '@geoengine/common';
import {PanelHeaderComponent} from '../../panel/panel-header/panel-header.component';
import {SpatialReferenceService} from '../../spatial-references/spatial-reference.service';
import {ProjectService} from '../project.service';

@Component({
    selector: 'geoengine-change-projection',
    templateUrl: './change-spatial-reference.component.html',
    styleUrls: ['./change-spatial-reference.component.scss'],
    changeDetection: ChangeDetectionStrategy.OnPush,
    imports: [PanelHeaderComponent, MatFormField, MatSelect, FormsModule, MatOption],
})
export class ChangeSpatialReferenceComponent {
    projectService = inject(ProjectService);
    protected spatialReferenceService = inject(SpatialReferenceService);

    readonly SpatialReferences: Array<NamedSpatialReference> = this.spatialReferenceService.getSpatialReferences();

    /** The entry of the spatial reference of the project, if the list has it */
    readonly spatialReference = computed(() => {
        const srsString = this.projectService.spatialReference()?.srsString;
        return this.SpatialReferences.find((v) => v.spatialReference.srsString === srsString);
    });

    async setSpatialReference(sref: NamedSpatialReference): Promise<void> {
        await this.projectService.setSpatialReference(new SpatialReference(sref.spatialReference.srsString));
    }
}
