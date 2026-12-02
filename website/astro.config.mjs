import { defineConfig } from 'astro/config';
import starlight from '@astrojs/starlight';

const site = (process.env.SITE_URL || 'https://justusepostgres.github.io').replace(/\/+$/, '');
const rawBase = process.env.BASE_PATH ?? '/pg_lamina';
const base = rawBase === '' || rawBase === '/' ? '/' : rawBase;
const basePrefix = base === '/' ? '' : base.replace(/\/+$/, '');
const ogImageUrl = `${site}${basePrefix}/brand/pg-lamina-social-preview.png`;

export default defineConfig({
  site,
  base,
  integrations: [
    starlight({
      title: 'pg_lamina',
      description:
        'Columnar analytics inside PostgreSQL. Convert heap tables into transactional Parquet segments and run vectorized analytical SQL via Apache DataFusion.',
      favicon: '/brand/pg-lamina-avatar.svg',
      logo: {
        light: './src/assets/pg-lamina-logo.svg',
        dark: './src/assets/pg-lamina-logo-dark.svg',
        replacesTitle: true,
      },
      social: [
        {
          icon: 'github',
          label: 'GitHub',
          href: 'https://github.com/justusepostgres/pg_lamina',
        },
      ],
      customCss: ['./src/styles/starlight.css'],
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
        {
          tag: 'link',
          attrs: {
            rel: 'preconnect',
            href: 'https://fonts.googleapis.com',
          },
        },
        {
          tag: 'link',
          attrs: {
            rel: 'preconnect',
            href: 'https://fonts.gstatic.com',
            crossorigin: true,
          },
        },
        {
          tag: 'link',
          attrs: {
            rel: 'stylesheet',
            href: 'https://fonts.googleapis.com/css2?family=Inter:wght@400;500;600;700&family=JetBrains+Mono:wght@400;500;600&display=swap',
          },
        },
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
