import {Component, ChangeDetectionStrategy, inject, input, resource} from '@angular/core';
import {MatProgressSpinner} from '@angular/material/progress-spinner';
import {
    MatTable,
    MatColumnDef,
    MatHeaderCellDef,
    MatHeaderCell,
    MatCellDef,
    MatCell,
    MatHeaderRowDef,
    MatHeaderRow,
    MatRowDef,
    MatRow,
} from '@angular/material/table';
import {Provenance} from '@geoengine/api-client';
import {Layer, NotificationService, GeoEngineError} from '@geoengine/common';
import {LayoutService} from '../../layout.service';
import {ProjectService} from '../../project/project.service';

/** Whether the URI of a provenance entry is a web page that a link can open */
export function isWebLink(uri: string | undefined): boolean {
    if (!uri) {
        return false;
    }
    try {
        const protocol = new URL(uri).protocol;
        return protocol === 'http:' || protocol === 'https:';
    } catch {
        return false;
    }
}

@Component({
    selector: 'geoengine-provenance-table',
    templateUrl: './provenance-table.component.html',
    styleUrls: ['./provenance-table.component.scss'],
    changeDetection: ChangeDetectionStrategy.OnPush,
    imports: [
        MatProgressSpinner,
        MatTable,
        MatColumnDef,
        MatHeaderCellDef,
        MatHeaderCell,
        MatCellDef,
        MatCell,
        MatHeaderRowDef,
        MatHeaderRow,
        MatRowDef,
        MatRow,
    ],
})
export class ProvenanceTableComponent {
    protected readonly projectService = inject(ProjectService);
    protected readonly notificationService = inject(NotificationService);

    readonly layer = input<Layer>();

    displayedColumns: Array<string> = ['citation', 'license', 'uri'];

    readonly isWebLink = isWebLink;

    private readonly provenance = resource({
        params: () => this.layer()?.workflowId,
        loader: async ({params: workflowId}): Promise<Array<Provenance>> => {
            try {
                const entries = await this.projectService.getProcessingGraphProvenance(workflowId);
                return entries.map(({provenance}) => provenance);
            } catch (error) {
                this.notificationService.error(await GeoEngineError.toText(error, 'Could not load the provenance'));
                return [];
            }
        },
    });

    readonly dataSource = this.provenance.value;
    readonly isLoading = this.provenance.isLoading;

    readonly loadingSpinnerDiameterPx: number = 3 * LayoutService.remInPx;
}
