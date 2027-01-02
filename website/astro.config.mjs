import { defineConfig } from 'astro/config';
import starlight from '@astrojs/starlight';
import { codeThemes } from './src/styles/code-themes.mjs';

const site = (process.env.SITE_URL || 'https://justusepostgres.github.io').replace(/\/+$/, '');
const rawBase = process.env.BASE_PATH ?? '/pg_lamina';
const base = rawBase === '' || rawBase === '/' ? '/' : rawBase;
const basePrefix = base === '/' ? '' : base.replace(/\/+$/, '');
const ogImageUrl = `${site}${basePrefix}/brand/pg-lamina-social-preview.png`;

// The landing page writes the same key. A page restored by the back button, or open in
// another tab, does not run Starlight's own theme script again, so it re-reads the key here.
const themeSync = `{
  const sync = () => {
    let t; try { t = localStorage.getItem('starlight-theme') } catch {}
    document.documentElement.dataset.theme = t || (matchMedia('(prefers-color-scheme: light)').matches ? 'light' : 'dark');
    document.querySelectorAll('starlight-theme-select select').forEach((s) => { s.value = t || 'auto' });
  };
  addEventListener('pageshow', (e) => { if (e.persisted) sync() });
  addEventListener('storage', (e) => { if (e.key === 'starlight-theme') sync() });
}`;

export default defineConfig({
  site,
  base,
  integrations: [
    starlight({
      title: 'pg_lamina',
      description:
        'Scan compressed columns with a native Rust SIMD engine. Send analytical SQL through your existing PostgreSQL connection.',
      favicon: '/icon.svg',
      social: [
        {
          icon: 'github',
          label: 'GitHub',
          href: 'https://github.com/justusepostgres/pg_lamina',
        },
      ],
      components: { PageTitle: './src/components/DocsTitle.astro' },
      customCss: ['./src/styles/starlight.css'],
      expressiveCode: {
        themes: codeThemes,
        useStarlightUiThemeColors: true,
        defaultProps: { frame: 'none' },
        styleOverrides: {
          borderRadius: '0',
          borderColor: 'var(--sl-color-hairline)',
          codeBackground: 'var(--code-bg)',
          codeFontFamily: 'var(--__sl-font-mono)',
          codeFontSize: '0.875rem',
          codeLineHeight: '1.7',
          codePaddingBlock: '1.1rem',
          codePaddingInline: '1.25rem',
          focusBorder: 'var(--sl-color-accent)',
        },
      },
      head: [
        {
          tag: 'meta',
          attrs: {
            property: 'og:image',
            content: ogImageUrl,
          },
        },
        {
          tag: 'meta',
          attrs: {
            name: 'twitter:card',
            content: 'summary_large_image',
          },
        },
        {
          tag: 'meta',
          attrs: {
            name: 'twitter:image',
            content: ogImageUrl,
          },
        },
        ...['imbue', 'piazzolla'].map((font) => ({
          tag: 'link',
          attrs: {
            rel: 'preload',
            as: 'font',
            type: 'font/woff2',
            href: `${basePrefix}/fonts/${font}.woff2`,
            crossorigin: true,
          },
        })),
        { tag: 'script', content: themeSync },
      ],
      sidebar: [
        {
          label: 'Getting Started',
          items: [
            { label: 'Overview', slug: 'docs/overview' },
            { label: 'Quick Start', slug: 'docs/quick-start' },
            { label: 'Installation', slug: 'docs/installation' },
          ],
        },
        {
          label: 'Guides',
          items: [
            { label: 'Configuration & Tuning', slug: 'docs/configuration' },
            { label: 'ClickBench Benchmarks', slug: 'docs/benchmarks' },
            { label: 'Operations & Development', slug: 'docs/operations' },
          ],
        },
        {
          label: 'Reference',
          items: [
            { label: 'SQL Reference', slug: 'docs/sql-reference' },
            { label: 'Supported Types & Limitations', slug: 'docs/types-and-limitations' },
          ],
        },
      ],
    }),
  ],
});
