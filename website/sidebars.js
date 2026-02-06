/** @type {import('@docusaurus/plugin-content-docs').SidebarsConfig} */
const sidebars = {
  docsSidebar: [
    {
      type: 'category',
      label: 'Getting Started',
      collapsed: false,
      items: [
        'getting-started/installation',
        'getting-started/quick-start',
      ],
    },
    {
      type: 'category',
      label: 'Architecture',
      collapsed: false,
      items: [
        'architecture/overview',
        'architecture/tcp-demultiplexing',
        'architecture/grpc-upstream',
      ],
    },
    {
      type: 'category',
      label: 'Configuration',
      items: [
        'configuration/server',
        'configuration/upstream',
        'configuration/management-server',
      ],
    },
    {
      type: 'category',
      label: 'Deployment',
      items: [
        'deployment/docker',
        'deployment/kubernetes',
        'deployment/scaling',
      ],
    },
    {
      type: 'category',
      label: 'Development',
      items: [
        'development/building',
        'development/testing',
        'development/contributing',
      ],
    },
  ],
};

export default sidebars;
