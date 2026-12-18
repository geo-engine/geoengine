import {describe, expect, it} from 'vitest';
import {LAYER_DETAIL_VIEW_MIN_HEIGHT_PX, LayoutService, PanelConfig} from './layout.service';

class DummyPanelComponent {}

describe('LayoutService', () => {
    describe('calculateLayerDetailViewHeight', () => {
        it('takes the share of the map height', () => {
            expect(LayoutService.calculateLayerDetailViewHeight(1 / 3, 900)).toBe(300);
        });

        it('keeps the minimum height', () => {
            expect(LayoutService.calculateLayerDetailViewHeight(0.1, 900)).toBe(LAYER_DETAIL_VIEW_MIN_HEIGHT_PX);
        });

        it('covers at most two thirds of the map', () => {
            expect(LayoutService.calculateLayerDetailViewHeight(0.9, 900)).toBe(600);
            expect(LayoutService.calculateLayerDetailViewHeight(1 / 3, 240)).toBe(160);
        });
    });

    describe('back panel', () => {
        const panelConfig: PanelConfig = {component: DummyPanelComponent};

        it('returns to the panel before if the panel keeps it', () => {
            const layoutService = new LayoutService();
            layoutService.setPanel(panelConfig);

            layoutService.setPanel({component: DummyPanelComponent, keepParent: true});

            expect(layoutService.backPanel()).toBe(panelConfig);
        });

        it('returns to the parent of the panel', () => {
            const layoutService = new LayoutService();

            layoutService.setPanel({component: DummyPanelComponent, parent: panelConfig});

            expect(layoutService.backPanel()).toBe(panelConfig);
        });

        it('has none for a panel without parent', () => {
            const layoutService = new LayoutService();
            layoutService.setPanel(panelConfig);

            layoutService.setPanel({component: DummyPanelComponent});

            expect(layoutService.backPanel()).toBeUndefined();
        });
    });

    describe('map mode', () => {
        const panelConfig: PanelConfig = {component: DummyPanelComponent};

        it('hides all panels and restores them afterwards', () => {
            const layoutService = new LayoutService();
            layoutService.setLayerListVisibility(true);
            layoutService.setLayerDetailViewVisibility(true);
            layoutService.setPanel(panelConfig);

            layoutService.enterMapMode();

            expect(layoutService.mapMode()).toBe(true);
            expect(layoutService.isLayerListVisible()).toBe(false);
            expect(layoutService.isLayerDetailViewVisible()).toBe(false);

            layoutService.exitMapMode();

            expect(layoutService.mapMode()).toBe(false);
            expect(layoutService.isLayerListVisible()).toBe(true);
            expect(layoutService.isLayerDetailViewVisible()).toBe(true);
        });

        it('keeps the content of the panel, so that its component keeps its state', () => {
            const layoutService = new LayoutService();
            layoutService.setPanel(panelConfig);

            layoutService.enterMapMode();

            expect(layoutService.panel()).toBe(panelConfig);

            layoutService.exitMapMode();

            expect(layoutService.panel()).toBe(panelConfig);
        });

        it('restores closed panels as closed', () => {
            const layoutService = new LayoutService();
            layoutService.setLayerListVisibility(false);
            layoutService.setLayerDetailViewVisibility(false);

            layoutService.enterMapMode();
            layoutService.exitMapMode();

            expect(layoutService.isLayerListVisible()).toBe(false);
            expect(layoutService.isLayerDetailViewVisible()).toBe(false);
            expect(layoutService.panel()).toBeUndefined();
        });

        it('ends without restoring when a panel opens', () => {
            const layoutService = new LayoutService();
            layoutService.setLayerListVisibility(true);

            layoutService.enterMapMode();
            layoutService.setPanel(panelConfig);

            expect(layoutService.mapMode()).toBe(false);
            expect(layoutService.isLayerListVisible()).toBe(false);

            layoutService.exitMapMode();

            expect(layoutService.panel()).toBe(panelConfig);
        });
    });
});
