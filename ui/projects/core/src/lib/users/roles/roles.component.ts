import {ChangeDetectionStrategy, Component, computed, inject, viewChild} from '@angular/core';
import {MatPaginator} from '@angular/material/paginator';
import {MatTableDataSource, MatTable, MatColumnDef, MatCellDef, MatCell, MatRowDef, MatRow} from '@angular/material/table';
import {UserService} from '@geoengine/common';

/** The roles of the user, without the individual role of the user itself */
@Component({
    selector: 'geoengine-roles',
    templateUrl: './roles.component.html',
    styleUrls: ['./roles.component.scss'],
    changeDetection: ChangeDetectionStrategy.OnPush,
    imports: [MatTable, MatColumnDef, MatCellDef, MatCell, MatRowDef, MatRow, MatPaginator],
})
export class RolesComponent {
    private readonly userService = inject(UserService);

    protected readonly displayedColumns: string[] = ['roleName'];

    private readonly paginator = viewChild.required(MatPaginator);

    protected readonly roleNames = computed(() =>
        this.userService
            .roleDescriptions()
            ?.filter((roleDescription) => !roleDescription.individual)
            .map((roleDescription) => roleDescription.role.name),
    );

    protected readonly roleTable = computed(() => {
        const roleNames = this.roleNames();
        if (!roleNames) return undefined;

        const roleTable = new MatTableDataSource(roleNames);
        roleTable.paginator = this.paginator();
        return roleTable;
    });

    protected readonly numberOfRoles = computed(() => this.roleNames()?.length ?? 0);
}
