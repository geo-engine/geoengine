import {DestroyRef, afterNextRender, inject} from '@angular/core';
import {takeUntilDestroyed} from '@angular/core/rxjs-interop';
import {MatDialog} from '@angular/material/dialog';
import {ActivatedRoute, ParamMap} from '@angular/router';
import {mergeMap} from 'rxjs/operators';
import {LayersService, NotificationService, UserService} from '@geoengine/common';
import {GfBioCollectionDialogComponent} from './gfbio-collection/gfbio-collection-dialog.component';
import {HelpComponent} from './help/help.component';
import {SplashDialogComponent} from './splash-dialog/splash-dialog.component';
import {AppFlavor} from '../../app/app-flavor';

/** The configuration that only VAT uses, in the section `FLAVOR` of `assets/config.json`. */
export interface VatConfig {
    readonly GFBIO_COLLECTIONS: {
        /** The data connector of the GFBio collections, whose collections can be opened with the query parameter `collectionId`. */
        readonly DATA_CONNECTOR_ID: string;
    };
}

/**
 * VAT (Visualization, Analysis and Transformation System) of NFDI4Biodiversity:
 * the GIS with its own branding, a help panel, a splash dialog and links to GFBio collections.
 *
 * Build it with `ng build gis --configuration production,vat`.
 */
export const APP_FLAVOR: AppFlavor<VatConfig> = {
    configDefaults: {
        COMPONENTS: {
            MAP_INFO: {
                DEFAULT_MODE: 'resolution',
            },
            TASKS: {
                AVAILABLE: false,
            },
        },
        BRANDING: {
            LOGO_URL: 'assets/vat_logo.svg',
            LOGO_ALT_URL: 'assets/vat_logo_white.svg',
            // also set in the built `index.html` by the npm script `build-prod:vat`
            PAGE_TITLE: 'VAT: Visualization, Analysis and Transformation System',
            HOMEPAGE: {
                URL: 'https://www.gfbio.org',
                BUTTON_IMAGE_URL: 'assets/logo_gfbio.png',
                BUTTON_ALT_TEXT: 'GFBio Portal',
                BUTTON_TOOLTIP_TEXT: 'Back to GFBio Portal',
            },
        },
        ROUTES: {
            MANAGER: false,
        },
    },
    flavorConfigDefaults: {
        GFBIO_COLLECTIONS: {
            DATA_CONNECTOR_ID: 'f64e2d5b-3b80-476a-83f5-c330956b2909',
        },
    },
    additionalNavigationButtons: [
        {
            panelConfig: {component: HelpComponent},
            icon: {
                type: 'icon',
                name: 'help',
            },
            tooltip: 'Help',
        },
    ],
    initialize: openCollectionOrSplashDialog,
};

/**
 * Opens the GFBio collection of the query parameter `collectionId`.
 * Without one, it shows the splash dialog unless the user turned it off.
 */
function openCollectionOrSplashDialog(config: VatConfig): void {
    const route = inject(ActivatedRoute);
    const dialog = inject(MatDialog);
    const layersService = inject(LayersService);
    const userService = inject(UserService);
    const notificationService = inject(NotificationService);

    const openDialog = async (params: ParamMap): Promise<void> => {
        const collectionId = params.get('collectionId');
        if (collectionId) {
            try {
                const result = await layersService.getLayerCollectionItems(
                    config.GFBIO_COLLECTIONS.DATA_CONNECTOR_ID,
                    `collections/${collectionId}`,
                );
                dialog.open(GfBioCollectionDialogComponent, {data: {result}, maxWidth: '80vw'});
            } catch (error) {
                // e.g. an unknown collection; a rejection would also end the subscription to the query parameters
                notificationService.error(`Could not open the GFBio collection ${collectionId}: ${(error as Error).message}`);
            }
            return;
        }

        const showSplash = userService.getSettingFromLocalStorage(SplashDialogComponent.SPLASH_DIALOG_NAME);
        if (showSplash === null || JSON.parse(showSplash)) {
            dialog.open(SplashDialogComponent, {maxWidth: '80vw'});
        }
    };

    const destroyRef = inject(DestroyRef);

    afterNextRender(() => {
        route.queryParamMap
            .pipe(
                mergeMap((params) => openDialog(params)),
                takeUntilDestroyed(destroyRef),
            )
            .subscribe();
    });
}
