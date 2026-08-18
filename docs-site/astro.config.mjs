import { defineConfig } from 'astro/config';
import starlight from '@astrojs/starlight';
import starlightBlog from 'starlight-blog';

export default defineConfig({
  site: 'https://awslabs.github.io',
  base: '/nx-neptune',
  integrations: [
    starlight({
      title: 'nx-neptune',
      description:
        'Graph analytics for your data lake — powered by NetworkX and Amazon Neptune Analytics.',
      customCss: ['./src/styles/custom.css'],
      plugins: [
        starlightBlog({
          title: "What's New",
          prefix: 'news',
          authors: {
            nxNeptuneTeam: {
              name: 'nx-neptune team',
              title: 'Maintainers',
              url: 'https://github.com/awslabs/nx-neptune',
            },
            andrewCarbonetto: { name: 'Andrew Carbonetto', url: 'https://github.com/acarbonetto' },
            andyKwok: { name: 'Andy Kwok (Hiu Fung)', url: 'https://github.com/andy-k-improving' },
            laurenCutlip : { name: 'Lauren Cutlip' },
            ozanEken: { name: 'Ozan Eken' },
          },
        }),
      ],
      social: [
        { icon: 'github', label: 'GitHub', href: 'https://github.com/awslabs/nx-neptune' },
      ],
      head: [
        {
          tag: 'link',
          attrs: {
            rel: 'stylesheet',
            href: 'https://fonts.googleapis.com/css2?family=Inter:wght@400;500;600;700;800&family=JetBrains+Mono:wght@400;500&display=swap',
          },
        },
      ],
      sidebar: [
        { label: 'Overview', slug: 'overview' },
        {
          label: 'Getting Started',
          items: [
            { label: 'Installation', slug: 'getting-started/installation' },
            { label: 'Prerequisites', slug: 'getting-started/prerequisites' },
            { label: 'Quick Start', slug: 'getting-started/quickstart' },
          ],
        },
        {
          label: 'Graph Over Data Lake',
          items: [
            { label: 'Session Manager', slug: 'data-lake/session-manager' },
            { label: 'Property Graph Schema', slug: 'data-lake/property-graph-schema' },
            { label: 'S3 Tables', slug: 'data-lake/s3-tables' },
            { label: 'S3 Vectors', slug: 'data-lake/s3-vectors' },
            { label: 'Databricks', slug: 'data-lake/databricks' },
            { label: 'Snowflake', slug: 'data-lake/snowflake' },
            { label: 'OpenSearch', slug: 'data-lake/opensearch' },
          ],
        },
        {
          label: 'Proxy UI',
          items: [
            { label: 'Setup', slug: 'proxy/setup' },
            { label: 'End-to-End Walkthrough', slug: 'proxy/walkthrough' },
          ],
        },
        {
          label: 'NetworkX Backend',
          items: [
            { label: 'Interface', slug: 'networkx-backend/interface' },
            { label: 'Algorithms', slug: 'networkx-backend/algorithms' },
          ],
        },
        {
          label: 'Reference',
          items: [
            { label: 'Project Structure', slug: 'reference/source-layout' },
            { label: 'Known Considerations', slug: 'reference/limitations' },
            { label: 'Deployment', slug: 'reference/deployment' },
          ],
        },
      ],
    }),
  ],
});
