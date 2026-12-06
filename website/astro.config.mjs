import { defineConfig } from 'astro/config';
import starlight from '@astrojs/starlight';

const OG_IMAGE = 'https://github.com/anyserve/anyserve/releases/download/media-v0.8/social-preview.png';

export default defineConfig({
  site: 'https://anyserve.github.io',
  base: '/anyserve',
  trailingSlash: 'ignore',
  integrations: [
    starlight({
      title: 'AnyServe',
      description: 'Outbound-only execution and scheduling control plane for GPUs, Macs, and robots behind NAT. Single Rust binary with durable recovery and embedded Web Console.',
      favicon: '/favicon.svg',
      head: [
        {
          tag: 'meta',
          attrs: { property: 'og:image', content: OG_IMAGE },
        },
        {
          tag: 'meta',
          attrs: { property: 'og:image:width', content: '1280' },
        },
        {
          tag: 'meta',
          attrs: { property: 'og:image:height', content: '640' },
        },
        {
          tag: 'meta',
          attrs: { name: 'twitter:card', content: 'summary_large_image' },
        },
        {
          tag: 'meta',
          attrs: { name: 'twitter:image', content: OG_IMAGE },
        },
      ],
      social: [
        { icon: 'github', label: 'GitHub', href: 'https://github.com/anyserve/anyserve' },
        { icon: 'external', label: 'Live Demo', href: 'https://anyserve.arcosx.org' },
      ],
      editLink: {
        baseUrl: 'https://github.com/anyserve/anyserve/edit/main/website/',
      },
      customCss: ['./src/styles/custom.css'],
      expressiveCode: {
        themes: ['github-light', 'github-dark'],
      },
      sidebar: [
        {
          label: 'Getting Started',
          items: [
            { slug: 'getting-started/install' },
            { slug: 'getting-started/quickstart' },
          ],
        },
        {
          label: 'Guides',
          items: [
            { slug: 'guides/architecture' },
            { slug: 'guides/python-sdk' },
            { slug: 'guides/configuration' },
            { slug: 'guides/deployment' },
            { slug: 'guides/console' },
          ],
        },
        {
          label: 'Examples',
          items: [
            { slug: 'examples/overview' },
            { slug: 'examples/openai' },
            { slug: 'examples/triton' },
            { slug: 'examples/yolo' },
            { slug: 'examples/vla' },
            { slug: 'examples/comfyui' },
            { slug: 'examples/ros2' },
          ],
        },
        {
          label: 'Reference',
          items: [
            { slug: 'reference/cli' },
            { slug: 'reference/benchmarks' },
            { slug: 'reference/limitations' },
          ],
        },
      ],
    }),
  ],
});
