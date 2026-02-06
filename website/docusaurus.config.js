import {themes as prismThemes} from 'prism-react-renderer';

/** @type {import('@docusaurus/types').Config} */
const config = {
  title: 'PersistentParadoxPlex',
  tagline: 'TCP load balancer that demultiplexes to gRPC upstream microservices',
  favicon: 'img/logo.svg',

  future: {
    v4: true,
  },

  url: 'https://tanguc.github.io',
  baseUrl: '/PersistentParadoxPlex/',

  organizationName: 'tanguc',
  projectName: 'PersistentParadoxPlex',
  deploymentBranch: 'gh-pages',
  trailingSlash: false,

  onBrokenLinks: 'throw',

  i18n: {
    defaultLocale: 'en',
    locales: ['en'],
  },

  presets: [
    [
      'classic',
      /** @type {import('@docusaurus/preset-classic').Options} */
      ({
        docs: {
          sidebarPath: './sidebars.js',
          editUrl: 'https://github.com/tanguc/PersistentParadoxPlex/tree/main/website/',
        },
        blog: false,
        theme: {
          customCss: './src/css/custom.css',
        },
      }),
    ],
  ],

  themeConfig:
    /** @type {import('@docusaurus/preset-classic').ThemeConfig} */
    ({
      colorMode: {
        defaultMode: 'dark',
        respectPrefersColorScheme: true,
      },
      navbar: {
        title: 'PersistentParadoxPlex',
        logo: {
          alt: 'PersistentParadoxPlex',
          src: 'img/logo.svg',
        },
        items: [
          {
            type: 'docSidebar',
            sidebarId: 'docsSidebar',
            position: 'left',
            label: 'Docs',
          },
          {
            href: 'https://github.com/tanguc/PersistentParadoxPlex',
            label: 'GitHub',
            position: 'right',
          },
        ],
      },
      footer: {
        style: 'dark',
        links: [
          {
            title: 'Docs',
            items: [
              {label: 'Getting Started', to: '/docs/getting-started/installation'},
              {label: 'Architecture', to: '/docs/architecture/overview'},
              {label: 'Configuration', to: '/docs/configuration/server'},
            ],
          },
          {
            title: 'More',
            items: [
              {label: 'GitHub', href: 'https://github.com/tanguc/PersistentParadoxPlex'},
              {label: 'Releases', href: 'https://github.com/tanguc/PersistentParadoxPlex/releases'},
            ],
          },
        ],
        copyright: `Copyright ${new Date().getFullYear()} PersistentParadoxPlex. MIT License.`,
      },
      prism: {
        theme: prismThemes.github,
        darkTheme: prismThemes.dracula,
        additionalLanguages: ['bash', 'toml', 'yaml', 'rust', 'json', 'protobuf'],
      },
    }),
};

export default config;
