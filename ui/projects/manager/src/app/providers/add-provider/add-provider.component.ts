import {Component, inject, ChangeDetectionStrategy} from '@angular/core';
import {FormsModule} from '@angular/forms';
import {MatButton} from '@angular/material/button';
import {MatCard, MatCardContent} from '@angular/material/card';
import {MatDialogRef, MatDialogTitle} from '@angular/material/dialog';
import {MatLabel} from '@angular/material/input';
import {MatOption, MatSelect} from '@angular/material/select';
import {MatSnackBar} from '@angular/material/snack-bar';
import {TypedDataProviderDefinition} from '@geoengine/api-client';
import {LayersService, GeoEngineError} from '@geoengine/common';
import {ProviderType} from '../provider-editor/provider-editor.component';
import {ProviderInputComponent} from '../provider-input/provider-input.component';

@Component({
    selector: 'geoengine-manager-add-provider',
    templateUrl: './add-provider.component.html',
    styleUrl: './add-provider.component.scss',
    changeDetection: ChangeDetectionStrategy.OnPush,
    imports: [FormsModule, ProviderInputComponent, MatDialogTitle, MatCard, MatCardContent, MatLabel, MatSelect, MatOption, MatButton],
})
export class AddProviderComponent {
    providerType: ProviderType = ProviderType.OTHER;
    provider: TypedDataProviderDefinition | undefined;

    protected readonly ProviderType = ProviderType;
    protected readonly Object = Object;

    private readonly layersService = inject(LayersService);
    private readonly dialogRef = inject<MatDialogRef<AddProviderComponent, string>>(MatDialogRef);
    private readonly matSnackBar = inject(MatSnackBar);

    async createProvider(): Promise<void> {
        try {
            const id = await this.layersService.addProvider(this.provider!);
            this.dialogRef.close(id);
        } catch (e) {
            const error = await GeoEngineError.toText(e, 'Unknown error while creating provider');
            this.matSnackBar.open(error, 'Close');
        }
    }

    setChangedDefinition(definition?: TypedDataProviderDefinition): void {
        this.provider = definition;
    }
}
