/**
 * The title of the browser tab: the name of the project before the title of the app, unless it is the default project.
 */
export function pageTitle(appTitle: string, projectName: string | undefined, defaultProjectName: string): string {
    const name = projectName?.trim();
    if (!name || name === defaultProjectName) {
        return appTitle;
    }
    return `${name} · ${appTitle}`;
}
