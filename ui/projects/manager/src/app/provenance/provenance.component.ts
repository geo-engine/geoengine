import {Component, input, ChangeDetectionStrategy, linkedSignal} from '@angular/core';
import {applyEach, form, FormField, required} from '@angular/forms/signals';
import {MatIconButton, MatButton} from '@angular/material/button';
import {MatIcon} from '@angular/material/icon';
import {MatFormField, MatLabel, MatInput} from '@angular/material/input';
import {MatDivider} from '@angular/material/list';
import {Provenance} from '@geoengine/api-client';
import {geoengineValidators} from '@geoengine/common';

interface ProvenanceListModel {
    provenance: Array<Provenance>;
}

const EMPTY_PROVENANCE: Provenance = {citation: '', license: '', uri: ''};

/**
 * Edits the provenance entries of a dataset. The parent reads the edited entries with `getProvenance`.
 */
@Component({
    selector: 'geoengine-manager-provenance',
    templateUrl: './provenance.component.html',
    styleUrl: './provenance.component.scss',
    changeDetection: ChangeDetectionStrategy.OnPush,
    imports: [FormField, MatDivider, MatFormField, MatLabel, MatInput, MatIconButton, MatIcon, MatButton],
})
export class ProvenanceComponent {
    readonly provenance = input<Array<Provenance>>();

    /** The entries of the form, which start again from the input when it changes */
    readonly model = linkedSignal<ProvenanceListModel>(() => ({provenance: (this.provenance() ?? []).map((p) => ({...p}))}));
    readonly form = form(this.model, (path) => {
        applyEach(path.provenance, (entry) => {
            for (const field of [entry.citation, entry.license, entry.uri]) {
                required(field);
                geoengineValidators.notOnlyWhitespace(field);
            }
        });
    });

    addEntry(): void {
        this.model.update(({provenance}) => ({provenance: [...provenance, {...EMPTY_PROVENANCE}]}));
        this.form().markAsDirty();
    }

    removeEntry(i: number): void {
        this.model.update(({provenance}) => ({provenance: provenance.filter((_, index) => index !== i)}));
        this.form().markAsDirty();
    }

    getProvenance(): Array<Provenance> {
        return this.model().provenance.map((p) => ({...p}));
    }
}
