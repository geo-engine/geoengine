import {Subject} from 'rxjs';
import {describe, expect, it} from 'vitest';
import {TabsService} from './tabs.service';

class FirstComponent {}
class SecondComponent {}

describe('TabsService', () => {
    it('replaces the current content', () => {
        const tabsService = new TabsService();

        tabsService.addComponent({name: 'first', component: FirstComponent});
        tabsService.addComponent({name: 'second', component: SecondComponent});

        expect(tabsService.activeTab?.component).toBe(SecondComponent);
    });

    it('keeps the content if it is the same', () => {
        const tabsService = new TabsService();

        tabsService.addComponent({name: 'first', component: FirstComponent, inputs: {id: 1}, equals: (a, b) => a.id === b.id});
        const tab = tabsService.activeTab;
        tabsService.addComponent({name: 'first', component: FirstComponent, inputs: {id: 1}, equals: (a, b) => a.id === b.id});

        expect(tabsService.activeTab).toBe(tab);
    });

    it('ignores the remove trigger of a replaced content', () => {
        const tabsService = new TabsService();
        const removeFirst = new Subject<void>();

        tabsService.addComponent({name: 'first', component: FirstComponent, removeTrigger: removeFirst});
        tabsService.addComponent({name: 'second', component: SecondComponent});
        removeFirst.next();

        expect(tabsService.activeTab?.component).toBe(SecondComponent);
    });

    it('empties the panel when the content is removed', () => {
        const tabsService = new TabsService();
        const remove = new Subject<void>();

        tabsService.addComponent({name: 'first', component: FirstComponent, removeTrigger: remove});
        remove.next();

        expect(tabsService.activeTab).toBeUndefined();
    });
});
