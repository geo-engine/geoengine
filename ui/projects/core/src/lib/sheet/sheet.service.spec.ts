import {BehaviorSubject, Subject} from 'rxjs';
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

    it('follows the name and the subtitle while it shows the content', () => {
        const sheetService = new SheetService();
        const name = new BehaviorSubject('first');
        const subtitle = new BehaviorSubject('1 feature');

        sheetService.show({name, subtitle, component: FirstComponent});
        name.next('renamed');
        subtitle.next('2 features');

        expect(sheetService.content()?.name()).toBe('renamed');
        expect(sheetService.content()?.subtitle()).toBe('2 features');
    });

    it('stops following the name of a replaced content', () => {
        const sheetService = new SheetService();
        const name = new BehaviorSubject('first');

        sheetService.show({name, component: FirstComponent});
        const first = sheetService.content();
        sheetService.show({name: 'second', component: SecondComponent});

        expect(name.observed).toBe(false);
        expect(first?.name()).toBe('first');
    });
});
