import {signal} from '@angular/core';
import {describe, expect, it} from 'vitest';
import {SheetService} from './sheet.service';

class FirstComponent {}
class SecondComponent {}

describe('SheetService', () => {
    it('replaces the current content', () => {
        const sheetService = new SheetService();

        sheetService.show({name: 'first', component: FirstComponent});
        sheetService.show({name: 'second', component: SecondComponent});

        expect(sheetService.content()?.component).toBe(SecondComponent);
    });

    it('keeps the content if it has the same component and id', () => {
        const sheetService = new SheetService();

        sheetService.show({name: 'first', component: FirstComponent, id: 'one'});
        const content = sheetService.content();
        sheetService.show({name: 'first', component: FirstComponent, id: 'one'});

        expect(sheetService.content()).toBe(content);
    });

    it('replaces the content of the same component with another id', () => {
        const sheetService = new SheetService();

        sheetService.show({name: 'first', component: FirstComponent, id: 'one'});
        sheetService.show({name: 'first', component: FirstComponent, id: 'two'});

        expect(sheetService.content()?.id).toBe('two');
    });

    it('ignores the removal of a replaced content', () => {
        const sheetService = new SheetService();
        const isFirstRemoved = signal(false);

        sheetService.show({name: 'first', component: FirstComponent, isRemoved: isFirstRemoved});
        sheetService.show({name: 'second', component: SecondComponent});
        isFirstRemoved.set(true);

        expect(sheetService.content()?.component).toBe(SecondComponent);
    });

    it('empties the sheet when the content is removed', () => {
        const sheetService = new SheetService();
        const isRemoved = signal(false);

        sheetService.show({name: 'first', component: FirstComponent, isRemoved});
        isRemoved.set(true);

        expect(sheetService.content()).toBeUndefined();
    });

    it('empties the sheet when it closes', () => {
        const sheetService = new SheetService();

        sheetService.show({name: 'first', component: FirstComponent});
        sheetService.close();

        expect(sheetService.content()).toBeUndefined();
    });

    it('follows the name and the subtitle while it shows the content', () => {
        const sheetService = new SheetService();
        const name = signal('first');
        const subtitle = signal('1 feature');

        sheetService.show({name, subtitle, component: FirstComponent});
        name.set('renamed');
        subtitle.set('2 features');

        expect(sheetService.content()?.name()).toBe('renamed');
        expect(sheetService.content()?.subtitle()).toBe('2 features');
    });

    it('shows a removed content again when it is shown anew', () => {
        const sheetService = new SheetService();
        const isRemoved = signal(true);

        sheetService.show({name: 'first', component: FirstComponent, id: 'one', isRemoved});
        sheetService.show({name: 'first', component: FirstComponent, id: 'one'});

        expect(sheetService.content()?.id).toBe('one');
    });
});
