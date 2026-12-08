import {firstValueFrom, of} from 'rxjs';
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

    it('streams the height of the layer detail view', async () => {
        const layoutService = new LayoutService();
        layoutService.setLayerDetailViewHeightPercentage(0.5);

        expect(await firstValueFrom(layoutService.getLayerDetailViewHeightStream(of(800)))).toBe(400);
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
            expect(layoutService.getLayerListVisibility()).toBe(false);
            expect(layoutService.getLayerDetailViewVisibility()).toBe(false);

            layoutService.exitMapMode();

            expect(layoutService.mapMode()).toBe(false);
            expect(layoutService.getLayerListVisibility()).toBe(true);
            expect(layoutService.getLayerDetailViewVisibility()).toBe(true);
        });

        it('keeps the content of the panel, so that its component keeps its state', () => {
            const layoutService = new LayoutService();
            layoutService.setPanel(panelConfig);

            layoutService.enterMapMode();

            expect(layoutService.getPanel()).toBe(panelConfig);

            layoutService.exitMapMode();

            expect(layoutService.getPanel()).toBe(panelConfig);
        });

        it('restores closed panels as closed', () => {
            const layoutService = new LayoutService();
            layoutService.setLayerListVisibility(false);
            layoutService.setLayerDetailViewVisibility(false);

            layoutService.enterMapMode();
            layoutService.exitMapMode();

            expect(layoutService.getLayerListVisibility()).toBe(false);
            expect(layoutService.getLayerDetailViewVisibility()).toBe(false);
            expect(layoutService.getPanel()).toBeUndefined();
        });

        it('ends without restoring when a panel opens', () => {
            const layoutService = new LayoutService();
            layoutService.setLayerListVisibility(true);

            layoutService.enterMapMode();
            layoutService.setPanel(panelConfig);

            expect(layoutService.mapMode()).toBe(false);
            expect(layoutService.getLayerListVisibility()).toBe(false);

            layoutService.exitMapMode();

            expect(layoutService.getPanel()).toBe(panelConfig);
        });
    });
});
