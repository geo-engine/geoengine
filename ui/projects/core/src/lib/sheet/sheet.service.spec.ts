import {Subject} from 'rxjs';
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

    it('keeps the content if it is the same', () => {
        const sheetService = new SheetService();

        sheetService.show({name: 'first', component: FirstComponent, inputs: {id: 1}, equals: (a, b) => a.id === b.id});
        const content = sheetService.content();
        sheetService.show({name: 'first', component: FirstComponent, inputs: {id: 1}, equals: (a, b) => a.id === b.id});

        expect(sheetService.content()).toBe(content);
    });

    it('ignores the remove trigger of a replaced content', () => {
        const sheetService = new SheetService();
        const removeFirst = new Subject<void>();

        sheetService.show({name: 'first', component: FirstComponent, removeTrigger: removeFirst});
        sheetService.show({name: 'second', component: SecondComponent});
        removeFirst.next();

        expect(sheetService.content()?.component).toBe(SecondComponent);
    });

    it('empties the sheet when the content is removed', () => {
        const sheetService = new SheetService();
        const remove = new Subject<void>();

        sheetService.show({name: 'first', component: FirstComponent, removeTrigger: remove});
        remove.next();

        expect(sheetService.content()).toBeUndefined();
    });

    it('empties the sheet when it closes', () => {
        const sheetService = new SheetService();

        sheetService.show({name: 'first', component: FirstComponent});
        sheetService.close();

        expect(sheetService.content()).toBeUndefined();
    });
});
