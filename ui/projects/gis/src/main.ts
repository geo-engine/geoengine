import {provideHttpClient, withInterceptorsFromDi} from '@angular/common/http';
import {provideAppInitializer, inject, importProvidersFrom, provideZonelessChangeDetection} from '@angular/core';
import {MAT_CARD_CONFIG} from '@angular/material/card';
import {MAT_FORM_FIELD_DEFAULT_OPTIONS} from '@angular/material/form-field';
import {BrowserModule, bootstrapApplication} from '@angular/platform-browser';
import {CommonConfig, NotificationService, RandomColorService, UserService} from '@geoengine/common';
import {
    CoreConfig,
    LayoutService,
    MapService,
    MapState,
    ProjectService,
    PanelRef,
    SpatialReferenceService,
    SheetService,
} from '@geoengine/core';
import {AppConfig as ManagerAppConfig} from '@geoengine/manager/config';
import {AppConfig} from './app/app-config.service';
import {AppRoutingModule} from './app/app-routing.module';
import {AppComponent} from './app/app.component';

bootstrapApplication(AppComponent, {
    providers: [
        provideZonelessChangeDetection(),
        importProvidersFrom(BrowserModule, AppRoutingModule),
        {provide: MAT_FORM_FIELD_DEFAULT_OPTIONS, useValue: {appearance: 'fill'}},
        {provide: MAT_CARD_CONFIG, useValue: {appearance: 'outlined'}},
        AppConfig,
        ManagerAppConfig,
        {
            provide: CoreConfig,
            useExisting: AppConfig,
        },
        {
            provide: CommonConfig,
            useExisting: AppConfig,
        },
        provideAppInitializer(() => {
            const initializerFn = (
                (config: AppConfig, managerConfig: ManagerAppConfig) => (): Promise<void> =>
                    Promise.all([config.load(), managerConfig.load()]).then(() => void 0)
            )(inject(AppConfig), inject(ManagerAppConfig));
            return initializerFn();
        }),
        LayoutService,
        MapService,
        NotificationService,
        ProjectService,
        {provide: MapState, useExisting: ProjectService},
        RandomColorService,
        PanelRef,
        SpatialReferenceService,
        UserService,
        SheetService,
        provideHttpClient(withInterceptorsFromDi()),
    ],
}).catch((err) => console.error(err));
