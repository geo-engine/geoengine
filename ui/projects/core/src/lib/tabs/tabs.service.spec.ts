import {Subject} from 'rxjs';
import {describe, expect, it} from 'vitest';
import {TabsService} from './tabs.service';

class FirstComponent {}
class SecondComponent {}

describe('TabsService', () => {
    it('replaces the current content', () => {
        const tabsService = new TabsService();

        tabsService.show({name: 'first', component: FirstComponent});
        tabsService.show({name: 'second', component: SecondComponent});

        expect(tabsService.content()?.component).toBe(SecondComponent);
    });

    it('keeps the content if it is the same', () => {
        const tabsService = new TabsService();

        tabsService.show({name: 'first', component: FirstComponent, inputs: {id: 1}, equals: (a, b) => a.id === b.id});
        const content = tabsService.content();
        tabsService.show({name: 'first', component: FirstComponent, inputs: {id: 1}, equals: (a, b) => a.id === b.id});

        expect(tabsService.content()).toBe(content);
    });

    it('ignores the remove trigger of a replaced content', () => {
        const tabsService = new TabsService();
        const removeFirst = new Subject<void>();

        tabsService.show({name: 'first', component: FirstComponent, removeTrigger: removeFirst});
        tabsService.show({name: 'second', component: SecondComponent});
        removeFirst.next();

        expect(tabsService.content()?.component).toBe(SecondComponent);
    });

    it('empties the sheet when the content is removed', () => {
        const tabsService = new TabsService();
        const remove = new Subject<void>();

        tabsService.show({name: 'first', component: FirstComponent, removeTrigger: remove});
        remove.next();

        expect(tabsService.content()).toBeUndefined();
    });

    it('empties the sheet when it closes', () => {
        const tabsService = new TabsService();

        tabsService.show({name: 'first', component: FirstComponent});
        tabsService.close();

        expect(tabsService.content()).toBeUndefined();
    });
});
