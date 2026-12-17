import {describe, expect, it} from 'vitest';
import {
    CLOUD_COVER_DECLARATION,
    cloudCoverOf,
    cloudCoverParameters,
    declaresCloudCover,
    formatUrlCloudCover,
    layerParametersQuery,
    parseCloudCover,
} from './cloud-cover';

describe('the maximum cloud cover', () => {
    it('is declared by the metadata of a layer', () => {
        expect(declaresCloudCover({[CLOUD_COVER_DECLARATION]: '["_:provider:`dataset/s2`"]'})).toBe(true);
        expect(declaresCloudCover(Object.fromEntries([['edv:presetKey', 'rgb']]))).toBe(false);
        expect(declaresCloudCover(undefined)).toBe(false);
    });

    it('is a parameter of a layer that declares it, and none at 100 %', () => {
        expect(cloudCoverParameters(20.5, true)).toEqual({maxCloudCover: 20.5});
        expect(cloudCoverParameters(0, true)).toEqual({maxCloudCover: 0});
        expect(cloudCoverParameters(100, true)).toEqual({});
        // the backend refuses the parameter for a layer without the declaration
        expect(cloudCoverParameters(20, false)).toEqual({});
        expect(cloudCoverOf(cloudCoverParameters(20, true))).toBe(20);
        expect(cloudCoverOf({})).toBeUndefined();
    });

    it('goes into the URL below 100 % and back', () => {
        for (const value of [0, 20, 20.5, 99.9]) {
            expect(parseCloudCover(formatUrlCloudCover(value))).toBe(value);
        }
        expect(formatUrlCloudCover(100)).toBeNull();
        expect(parseCloudCover(null)).toBeUndefined();
        expect(parseCloudCover(undefined)).toBeUndefined();
        expect(parseCloudCover('')).toBeUndefined();
        expect(parseCloudCover('cloudy')).toBeUndefined();
        expect(parseCloudCover('-1')).toBeUndefined();
        expect(parseCloudCover('100.5')).toBeUndefined();
        expect(parseCloudCover('100')).toBe(100);
    });

    it('makes a query of the parameters of a layer, empty without them', () => {
        expect(layerParametersQuery({})).toBe('');
        expect(layerParametersQuery({maxCloudCover: 20.5})).toBe('?maxCloudCover=20.5');
    });
});
