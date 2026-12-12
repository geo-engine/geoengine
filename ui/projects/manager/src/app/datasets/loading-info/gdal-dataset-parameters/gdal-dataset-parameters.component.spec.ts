import {TestBed} from '@angular/core/testing';
import {describe, expect, it} from 'vitest';
import {GdalDatasetParametersComponent} from './gdal-dataset-parameters.component';

describe('GdalDatasetParametersComponent', () => {
    function rendered(rows: number | null, columns: number | null): {invalid: boolean; errors: string[]} {
        const form = GdalDatasetParametersComponent.setUpPlaceholderForm();
        form.controls.tileSize.setValue({rows, columns});
        const fixture = TestBed.createComponent(GdalDatasetParametersComponent);
        fixture.componentRef.setInput('form', form);
        fixture.detectChanges();
        const errors = Array.from((fixture.nativeElement as HTMLElement).querySelectorAll('mat-error')).map(
            (error) => error.textContent?.trim() ?? '',
        );
        return {invalid: form.controls.tileSize.invalid, errors};
    }

    it('shows an error for a tile size with only one axis', () => {
        expect(rendered(1024, null)).toEqual({invalid: true, errors: ['Set both tile rows and columns, or neither.']});
        expect(rendered(null, null)).toEqual({invalid: false, errors: []});
        expect(rendered(1024, 2048)).toEqual({invalid: false, errors: []});
    });

    it('accepts only whole pixels as tile size', () => {
        expect(rendered(1024.5, 1024).invalid).toBe(true);
        expect(rendered(1024, 1024.5).invalid).toBe(true);
    });
});
