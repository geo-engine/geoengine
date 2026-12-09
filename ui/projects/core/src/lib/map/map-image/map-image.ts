import {Signal, inject, signal} from '@angular/core';
import {NotificationService, errorMessage} from '@geoengine/common';
import {MapContainerComponent} from '../map-container/map-container.component';

/**
 * The file name of a map image, e.g., `2014-04-01_My_Project.png`, from the time of the map and a name,
 * e.g., of the project or of the layer.
 */
export function mapImageFilename(time: string | undefined, name: string | undefined, fallbackName = 'map'): string {
    const [date] = (time ?? new Date().toISOString()).split('T');
    const usableName = (name ?? '').replace(/[^\p{L}\p{N}._-]+/gu, '_').replace(/^_+|_+$/g, '') || fallbackName;
    return `${date}_${usableName}.png`;
}

/** The download of the map as it is shown, without the panels, as an image */
export interface MapImageDownload {
    /** Whether the image is being created, e.g., for a spinner, since it waits for the tiles of the map */
    readonly loading: Signal<boolean>;
    /**
     * Downloads the image of `map` as `filename`, after `decorate` changed it, e.g., to add a citation.
     * It does nothing while another image is being created, and it notifies the user if the image cannot be created.
     */
    download(map: MapContainerComponent, filename: string, decorate?: (mapImage: string) => Promise<string>): Promise<void>;
}

/** Creates the download of map images in an injection context, e.g., in the constructor of a component */
export function mapImageDownload(): MapImageDownload {
    const notificationService = inject(NotificationService);
    const loading = signal(false);

    return {
        loading: loading.asReadonly(),
        async download(map: MapContainerComponent, filename: string, decorate?: (mapImage: string) => Promise<string>): Promise<void> {
            if (loading()) {
                return;
            }
            loading.set(true);

            try {
                const mapImage = await map.mapAsImage();
                const link = document.createElement('a');
                link.href = decorate ? await decorate(mapImage) : mapImage;
                link.download = filename;
                link.click();
                link.remove();
            } catch (error) {
                notificationService.error(`The map image could not be created: ${errorMessage(error)}`);
            } finally {
                loading.set(false);
            }
        },
    };
}
