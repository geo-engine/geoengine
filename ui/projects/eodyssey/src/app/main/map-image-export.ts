/**
 * Wraps the given text to fit within the specified maximum width.
 * Returns an array of lines.
 */
function wrapText(context: CanvasRenderingContext2D, text: string, maxWidth: number): string[] {
    const words = text.split(/\s+/).filter(Boolean);
    if (words.length === 0) {
        return [''];
    }

    const lines: string[] = [];
    let currentLine = words[0];

    for (let index = 1; index < words.length; index++) {
        const candidate = `${currentLine} ${words[index]}`;
        if (context.measureText(candidate).width <= maxWidth) {
            currentLine = candidate;
            continue;
        }

        lines.push(currentLine);
        currentLine = words[index];
    }

    lines.push(currentLine);
    return lines;
}

/** Loads the image at the given URL. */
function loadImage(src: string): Promise<HTMLImageElement> {
    return new Promise<HTMLImageElement>((resolve, reject) => {
        const img = new Image();
        img.onload = (): void => resolve(img);
        img.onerror = (): void => reject(new Error(`Failed to load image ${src} for the map export.`));
        img.src = src;
    });
}

/**
 * Adds a citation and the logo of the app (if given) to the given map image.
 * A logo that fails to load is left out, so that it never breaks the download.
 */
export async function addCitationToMapImage(mapImage: string, citation: string, logoUrl?: string): Promise<string> {
    if (!citation && !logoUrl) return mapImage;

    const [image, logo] = await Promise.all([
        loadImage(mapImage),
        logoUrl ? loadImage(logoUrl).catch(() => undefined) : Promise.resolve(undefined),
    ]);
    if (!citation && !logo) return mapImage;

    const width = image.naturalWidth || image.width;
    const height = image.naturalHeight || image.height;

    const canvas = document.createElement('canvas');
    canvas.width = width;
    canvas.height = height;

    const context = canvas.getContext('2d');
    if (!context) return mapImage;

    const MIN_FONT_SIZE = 12;
    const FONT_SCALE_DIVISOR = 60;
    const FONT_WEIGHT = 600;
    const FONT_FAMILY = 'sans-serif';
    const TEXT_COLOR = 'rgba(255, 255, 255, 0.95)';
    // a translucent dark box in the bottom right corner, as the attribution of web maps, keeps the text readable
    const BACKGROUND_COLOR = 'rgba(0, 0, 0, 0.55)';
    const PADDING_PER_FONT_SIZE = 0.4;
    const CORNER_RADIUS_PER_FONT_SIZE = 0.3;
    const LOGO_HEIGHT_PER_LINE_HEIGHT = 2;

    const fontSize = Math.max(MIN_FONT_SIZE, Math.round(Math.min(width, height) / FONT_SCALE_DIVISOR));
    const lineHeight = fontSize * 1.2;
    const padding = fontSize * PADDING_PER_FONT_SIZE;

    const logoHeight = logo ? lineHeight * LOGO_HEIGHT_PER_LINE_HEIGHT : 0;
    const logoWidth = logo ? logoHeight * ((logo.naturalWidth || logo.width) / (logo.naturalHeight || logo.height)) : 0;
    // the gap between logo and text, only if there are both
    const logoGap = logo && citation ? padding : 0;

    // the box keeps its maximum width, the text wraps next to the logo
    const [maxBoxContentWidth] = goldenRatioSides(width);
    const maxTextWidth = Math.max(0, maxBoxContentWidth - logoWidth - logoGap);

    context.drawImage(image, 0, 0, width, height);
    context.font = `${FONT_WEIGHT} ${fontSize}px ${FONT_FAMILY}`;
    context.textBaseline = 'middle';

    const lines = citation ? wrapText(context, citation, maxTextWidth) : [];

    const textWidth = Math.min(maxTextWidth, Math.max(0, ...lines.map((line) => context.measureText(line).width)));
    const textHeight = lines.length * lineHeight;
    const contentHeight = Math.max(logoHeight, textHeight);
    const boxWidth = logoWidth + logoGap + textWidth + 2 * padding;
    const boxHeight = contentHeight + 2 * padding;
    const boxX = width - boxWidth;
    const boxY = height - boxHeight;

    // only the corner that points into the map is rounded, the others lie on the edges of the image
    context.fillStyle = BACKGROUND_COLOR;
    context.beginPath();
    context.roundRect(boxX, boxY, boxWidth, boxHeight, [fontSize * CORNER_RADIUS_PER_FONT_SIZE, 0, 0, 0]);
    context.fill();

    if (logo) {
        context.drawImage(logo, boxX + padding, boxY + padding + (contentHeight - logoHeight) / 2, logoWidth, logoHeight);
    }

    const textX = boxX + padding + logoWidth + logoGap;
    const textY = boxY + padding + (contentHeight - textHeight) / 2;
    context.fillStyle = TEXT_COLOR;
    lines.forEach((line, index) => {
        context.fillText(line, textX, textY + lineHeight * (index + 0.5), maxTextWidth);
    });

    return canvas.toDataURL('image/png');
}

/** Calculates the `[long side, short side]` of a rectangle based on the golden ratio given the total width. */
export function goldenRatioSides(totalWidth: number): [number, number] {
    const b = totalWidth / (1 + (1 + Math.sqrt(5)) / 2);
    const a = totalWidth - b;
    return [a, b];
}
