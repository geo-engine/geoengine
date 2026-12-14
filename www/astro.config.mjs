// @ts-check
import {defineConfig} from 'astro/config';
import tailwindcss from '@tailwindcss/vite';
import icon from 'astro-icon';
import mermaid from 'astro-mermaid';
import starlight from '@astrojs/starlight';
import openApiOperatorsPlugin from './plugins/astro-openapi.ts';
import pydocPlugin from './plugins/pydoc.ts';
import notebookPlugin from './plugins/notebook.ts';
import {generateFavicons} from './plugins/favicon.ts';
import starlightLinksValidator from 'starlight-links-validator';

// https://astro.build/config
export default defineConfig({
    site: 'https://www.geoengine.io',

    redirects: {
        '/docs/api/processing-graphs': '/docs/the-geo-engine/processing-graphs',
    },

    vite: {
        plugins: [
            tailwindcss(),
            generateFavicons({
                name: 'Geo Engine – Spatio-Temporal Geodata Processing',
                shortName: 'Geo Engine',
                description: 'Website about the Geo Engine platform',
                themeColor: '#d7e4a5',
                backgroundColor: '#ffffff',
            }),
        ],
    },

    integrations: [
        mermaid({
            theme: 'default',
            autoTheme: true,
            // the font of the site instead of the system fonts of Mermaid, so that diagrams look the same on every system
            mermaidConfig: {
                fontFamily: "'Poppins', sans-serif",
                themeVariables: {fontFamily: "'Poppins', sans-serif"},
            },
        }),
        icon(),
        openApiOperatorsPlugin({
            input: '../openapi.json',
            operatorsOutputDir: './src/content/docs/docs/operators',
            plotsOutputDir: './src/content/docs/docs/plots',
            endpointsOutputFile: './src/content/docs/docs/api/endpoints.md',
        }),
        pydocPlugin({
            outputDir: './src/content/docs/docs/python',
        }),
        notebookPlugin({
            input: '../python/examples/ai_agent_workflow.ipynb',
            output: './src/content/docs/docs/getting-started/ai-agents.md',
            sidebarOrder: 2,
        }),
        starlight({
            plugins: [starlightLinksValidator()],
            title: 'Geo Engine Docs',
            description: 'Documentation for the Geo Engine project.',
            logo: {
                src: './src/images/GeoEngine_Bildmarke.svg',
            },
            favicon: './src/images/GeoEngine_Bildmarke.svg',
            customCss: ['./src/styles/docs.css'],
            components: {
                SiteTitle: './src/components/TitleOverride.astro',
            },
            expressiveCode: {
                shiki: {
                    langAlias: {
                        'rust,ignore': 'rust',
                    },
                },
            },
            sidebar: [
                {
                    label: 'Welcome to Geo Engine Docs',
                    link: '/docs/',
                },
                {
                    label: 'Getting Started',
                    items: [{autogenerate: {directory: 'docs/getting-started'}}],
                    collapsed: false,
                },
                {
                    label: 'Concepts',
                    items: [{autogenerate: {directory: 'docs/the-geo-engine'}}],
                    collapsed: false,
                },
                {
                    label: 'Interfaces',
                    items: [{autogenerate: {directory: 'docs/api'}}],
                    collapsed: false,
                },
                {
                    label: 'Datatypes',
                    items: [{autogenerate: {directory: 'docs/datatypes'}}],
                    collapsed: false,
                },
                {
                    label: 'Operators',
                    items: [{autogenerate: {directory: 'docs/operators'}}],
                    collapsed: false,
                },
                {
                    label: 'Plots',
                    items: [{autogenerate: {directory: 'docs/plots'}}],
                    collapsed: false,
                },
                {
                    label: 'Python Library',
                    items: [{autogenerate: {directory: 'docs/python', collapsed: true}}],
                    collapsed: true,
                },
            ],
        }),
    ],
});
