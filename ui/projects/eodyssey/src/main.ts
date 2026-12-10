import {provideHttpClient, withInterceptorsFromDi} from '@angular/common/http';
import {provideAppInitializer, inject, importProvidersFrom, provideZonelessChangeDetection} from '@angular/core';
import {MAT_CARD_CONFIG} from '@angular/material/card';
import {DateAdapter, provideNativeDateAdapter} from '@angular/material/core';
import {MAT_FORM_FIELD_DEFAULT_OPTIONS} from '@angular/material/form-field';
import {BrowserModule, bootstrapApplication} from '@angular/platform-browser';
import {CommonConfig, NotificationService, RandomColorService, UserService} from '@geoengine/common';
import {CoreConfig, MapService, MapState, PanelRef, SpatialReferenceService} from '@geoengine/core';
import {AppConfig} from './app/app-config.service';
import {AppRoutingModule} from './app/app-routing.module';
import {AppComponent} from './app/app.component';
import {EodysseyMapStateService} from './app/map-state.service';
import {MondayDateAdapter} from './app/monday-date-adapter';

bootstrapApplication(AppComponent, {
    providers: [
        provideZonelessChangeDetection(),
        importProvidersFrom(BrowserModule, AppRoutingModule),
        {provide: MAT_FORM_FIELD_DEFAULT_OPTIONS, useValue: {appearance: 'fill'}},
        {provide: MAT_CARD_CONFIG, useValue: {appearance: 'outlined'}},
        AppConfig,
        {
            provide: CoreConfig,
            useExisting: AppConfig,
        },
        {
            provide: CommonConfig,
            useExisting: AppConfig,
        },
        provideAppInitializer(async () => {
            const config = inject(AppConfig);
            await config.load();
        }),
        MapService,
        NotificationService,
        EodysseyMapStateService,
        {provide: MapState, useExisting: EodysseyMapStateService},
        RandomColorService,
        PanelRef,
        SpatialReferenceService,
        UserService,
        provideNativeDateAdapter(),
        {provide: DateAdapter, useClass: MondayDateAdapter},
        provideHttpClient(withInterceptorsFromDi()),
    ],
}).catch((err) => console.error(err));
