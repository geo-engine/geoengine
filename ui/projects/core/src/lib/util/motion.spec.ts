import {describe, expect, it} from 'vitest';
import {panelMotionStyles} from './motion';

describe('panelMotionStyles', () => {
    it('sets the durations as CSS variables in milliseconds', () => {
        expect(panelMotionStyles({PANEL_ENTER: 300, PANEL_EXIT: 200})).toEqual({
            // eslint-disable-next-line @typescript-eslint/naming-convention
            '--geoengine-panel-enter-duration': '300ms',
            // eslint-disable-next-line @typescript-eslint/naming-convention
            '--geoengine-panel-exit-duration': '200ms',
        });
    });
});
