import {Component, Directive, TemplateRef, ViewContainerRef, computed, effect, inject, untracked} from '@angular/core';
import {UserService} from '@geoengine/common';

/** Shows its content only for a guest, and nothing while there is no session */
@Directive({
    selector: '[geoengineIfGuest]',
})
export class IfGuestDirective {
    private readonly userService = inject(UserService);
    private readonly templateRef = inject<TemplateRef<Component>>(TemplateRef);
    private readonly viewContainer = inject(ViewContainerRef);

    private readonly isShown = computed(() => this.userService.session() !== undefined && this.userService.isGuestUser());

    constructor() {
        effect(() => {
            const isShown = this.isShown();
            untracked(() => {
                this.viewContainer.clear();
                if (isShown) {
                    this.viewContainer.createEmbeddedView(this.templateRef).markForCheck();
                }
            });
        });
    }
}
