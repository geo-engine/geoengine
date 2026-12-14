import {afterNextRender, Component, effect, inject, input, signal, untracked, viewChild, ChangeDetectionStrategy} from '@angular/core';
import {FormControl, FormGroup, Validators, FormsModule, ReactiveFormsModule} from '@angular/forms';
import {MatOption} from '@angular/material/autocomplete';
import {MatIconButton, MatButton} from '@angular/material/button';
import {MatIcon} from '@angular/material/icon';
import {MatFormField, MatLabel, MatInput} from '@angular/material/input';
import {MatPaginator} from '@angular/material/paginator';
import {MatProgressSpinner} from '@angular/material/progress-spinner';
import {MatSelect} from '@angular/material/select';
import {MatSnackBar} from '@angular/material/snack-bar';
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
import {Permission, PermissionListing} from '@geoengine/api-client';
import {ConfirmationService, PermissionsService, ResourceType, UserService, GeoEngineError} from '@geoengine/common';
import {AppConfig} from '../app-config.service';

export interface PermissionForm {
    role: FormControl<string>;
    permission: FormControl<Permission>;
}

@Component({
    selector: 'geoengine-manager-permissions',
    templateUrl: './permissions.component.html',
    styleUrl: './permissions.component.scss',
    changeDetection: ChangeDetectionStrategy.OnPush,
    imports: [
        MatTable,
        MatColumnDef,
        MatHeaderCellDef,
        MatHeaderCell,
        MatCellDef,
        MatCell,
        MatIconButton,
        MatIcon,
        MatHeaderRowDef,
        MatHeaderRow,
        MatRowDef,
        MatRow,
        MatPaginator,
        FormsModule,
        ReactiveFormsModule,
        MatFormField,
        MatLabel,
        MatInput,
        MatSelect,
        MatOption,
        MatButton,
        MatProgressSpinner,
    ],
})
export class PermissionsComponent {
    private readonly permissionsService = inject(PermissionsService);
    private readonly userService = inject(UserService);
    private readonly snackBar = inject(MatSnackBar);
    private readonly confirmationService = inject(ConfirmationService);
    private readonly config = inject(AppConfig);

    readonly resourceType = input.required<ResourceType>();
    readonly resourceId = input.required<string>();

    readonly paginator = viewChild.required(MatPaginator);

    readonly loadingSpinnerDiameterPx: number = 3 * parseFloat(getComputedStyle(document.documentElement).fontSize);

    form: FormGroup<PermissionForm> = this.setUpForm();

    PERMISSIONS = [Permission.Read];

    source!: PermissionDataSource;

    constructor() {
        // the permissions of another resource
        effect(() => {
            this.resourceType();
            this.resourceId();
            untracked(() => this.setUpSource());
        });

        // the paginator exists after the first render
        afterNextRender(() => this.setUpSource());
    }

    /** Only an owner can remove permissions */
    get displayedColumns(): Array<string> {
        return this.source?.isOwner() ? OWNER_COLUMNS : READER_COLUMNS;
    }

    async removePermission(permission: PermissionListing): Promise<void> {
        const confirm = await this.confirmationService.confirm({action: 'delete', subject: 'permission'});

        if (!confirm) {
            return;
        }

        try {
            await this.permissionsService.removePermission(
                this.resourceType(),
                this.resourceId(),
                permission.role.id,
                permission.permission,
            );
            this.snackBar.open('Permission successfully deleted', 'Close', {duration: this.config.DEFAULTS.SNACKBAR_DURATION});
            this.source.refresh();
        } catch (error) {
            const errorMessage = await GeoEngineError.toText(error, 'Deleting permission failed.');
            this.snackBar.open(errorMessage, 'Close', {panelClass: ['error-snackbar']});
        }
    }

    async addPermission(): Promise<void> {
        const permission = this.form.controls.permission.value;

        const roleName = this.form.controls.role.value;
        let roleId;
        try {
            roleId = await this.userService.getRoleByName(roleName);
        } catch (error) {
            const errorMessage = await GeoEngineError.toText(error, 'Getting role by name failed.');
            this.snackBar.open(errorMessage, 'Close', {panelClass: ['error-snackbar']});
            return;
        }

        try {
            await this.permissionsService.addPermission(this.resourceType(), this.resourceId(), roleId, permission);
            this.snackBar.open('Permission successfully added', 'Close', {duration: this.config.DEFAULTS.SNACKBAR_DURATION});
            this.source.refresh();
        } catch (error) {
            const errorMessage = await GeoEngineError.toText(error, 'Adding permission failed.');
            this.snackBar.open(errorMessage, 'Close', {panelClass: ['error-snackbar']});
        }
    }

    protected loadPermissionsPage(): void {
        this.source.loadPermissions(this.paginator().pageIndex, this.paginator().pageSize);
    }

    protected setUpSource(): void {
        this.source = new PermissionDataSource(this.permissionsService, this.paginator(), this.resourceType(), this.resourceId());
        this.source.loadPermissions(0, 5);
    }

    private setUpForm(): FormGroup<PermissionForm> {
        return new FormGroup<PermissionForm>({
            role: new FormControl('', {
                nonNullable: true,
                validators: [Validators.required, Validators.minLength(1)],
            }),
            permission: new FormControl(Permission.Read, {
                nonNullable: true,
                validators: [Validators.required],
            }),
        });
    }
}

const OWNER_COLUMNS = ['roleName', 'roleId', 'permission', 'remove'];
const READER_COLUMNS = ['roleName', 'roleId', 'permission'];

/**
 * The permissions of a resource, one page at a time, for the table and its paginator.
 */
class PermissionDataSource {
    readonly isLoading = signal(false);

    private readonly _rows = signal<Array<PermissionListing>>([]);

    /** The permissions of the current page, for the `dataSource` of the table */
    readonly rows = this._rows.asReadonly();

    readonly isOwner = signal(false);

    constructor(
        private permissionsService: PermissionsService,
        private paginator: MatPaginator,
        private resourceType: ResourceType,
        private resourceId: string,
    ) {}

    refresh(): void {
        this.loadPermissions(this.paginator.pageIndex, this.paginator.pageSize);
    }

    loadPermissions(pageIndex: number, pageSize: number): void {
        this.isLoading.set(true);

        void this.permissionsService
            .getPermissions(this.resourceType, this.resourceId, pageIndex * pageSize, pageSize)
            .then((permissions) => {
                if (pageIndex * pageSize === 0) {
                    this.isOwner.set(permissions.length > 0 && permissions[0].permission === Permission.Owner);
                }
                // we do not know the number of items in total, so instead for each full page set the length to show the "next" button
                const isFullPage = permissions.length === pageSize;
                this.paginator.length = pageIndex * pageSize + permissions.length + (isFullPage ? 1 : 0);

                this._rows.set(permissions);
            })
            .finally(() => this.isLoading.set(false));
    }
}
