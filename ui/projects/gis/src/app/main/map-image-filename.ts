/**
 * The file name of a map image, e.g., `2014-04-01_My_Project.png`, from the project time and the project name.
 */
export function mapImageFilename(projectTime: string | undefined, projectName: string | undefined): string {
    const [date] = (projectTime ?? new Date().toISOString()).split('T');
    const name = (projectName ?? '').replace(/[^\p{L}\p{N}._-]+/gu, '_').replace(/^_+|_+$/g, '') || 'map';
    return `${date}_${name}.png`;
}
