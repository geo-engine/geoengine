import {
    Component,
    OnInit,
    ChangeDetectionStrategy,
    ElementRef,
    OnChanges,
    SimpleChanges,
    ChangeDetectorRef,
    inject,
    input,
    viewChild,
} from '@angular/core';
import {MatPaginator} from '@angular/material/paginator';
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
import {Layer} from '@geoengine/common';
import {ProvenanceDict} from '../../backend/backend.model';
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
export class ProvenanceTableComponent implements OnInit, OnChanges {
    protected readonly projectService = inject(ProjectService);
    protected readonly hostElement = inject<ElementRef<HTMLElement>>(ElementRef);
    protected readonly changeDetectorRef = inject(ChangeDetectorRef);

    readonly paginator = viewChild.required(MatPaginator);

    readonly layer = input<Layer>();

    displayedColumns: Array<string> = ['citation', 'license', 'uri'];

    readonly isWebLink = isWebLink;

    dataSource: Array<ProvenanceDict> = [];

    loading: boolean = true;

    readonly loadingSpinnerDiameterPx: number = 3 * LayoutService.remInPx;

    ngOnInit(): void {
        const layer = this.layer();
        if (layer) {
            this.selectLayer(layer);
        } else {
            this.dataSource = [];
        }
    }

    ngOnChanges(changes: SimpleChanges): void {
        if (changes.layer) {
            const layer = this.layer();
            if (layer) {
                this.selectLayer(layer);
            } else {
                this.dataSource = [];
            }
        }
    }

    selectLayer(layer: Layer): void {
        this.projectService.getProcessingGraphProvenance(layer.workflowId).subscribe((provenance) => {
            this.loading = false;

            const table = [];

            for (const item of provenance) {
                table.push({
                    citation: item.provenance.citation,
                    license: item.provenance.license,
                    uri: item.provenance.uri,
                });
            }

            this.dataSource = table;
            this.changeDetectorRef.markForCheck();
        });
    }
}
