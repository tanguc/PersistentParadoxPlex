import React from 'react';
import Layout from '@theme/Layout';
import Link from '@docusaurus/Link';
import useDocusaurusContext from '@docusaurus/useDocusaurusContext';
import CodeBlock from '@theme/CodeBlock';

const configExample = `[server]
host = "0.0.0.0"
port = 7999                    # TCP listener port

[[upstream]]
host = "127.0.0.1"
port = 45888                   # gRPC upstream target
alive_timeout = 30             # health check interval (seconds)
ready_timeout = 5              # readiness probe timeout

[management_server]
host = "0.0.0.0"
port = 8000                    # HTTP management API

[management_server.tls]
cert_path = ""
key_path = ""`;

const features = [
  {
    title: 'TCP Demultiplexing',
    description: 'Accept raw TCP connections and fan them out to multiple gRPC upstream microservices with fair round-robin distribution.',
  },
  {
    title: 'Socket Lifecycle',
    description: 'Automatic identification, UUID assignment, and lifecycle management for all downstream TCP connections.',
  },
  {
    title: 'gRPC Upstream',
    description: 'Upstream peers communicate via gRPC with health checks, readiness probes, and bidirectional streaming.',
  },
  {
    title: 'Management API',
    description: 'HTTP API for dynamic control of upstream and downstream peers, with optional TLS.',
  },
  {
    title: 'Language Agnostic',
    description: 'Generic Protobuf definitions let upstream services use any language -- Go, Java, Python, Node, etc.',
  },
  {
    title: 'Built in Rust',
    description: 'High performance and memory safety with async I/O via Tokio. No garbage collector, no runtime overhead.',
  },
];

function HeroSection() {
  return (
    <header className="landing-hero">
      <div className="container">
        <div className="landing-hero__content">
          <div className="landing-hero__text">
            <h1 className="landing-hero__title">
              Demultiplex TCP sockets<br />
              <span className="landing-hero__highlight">to gRPC microservices</span>
            </h1>
            <p className="landing-hero__subtitle">
              PersistentParadoxPlex sits between your raw TCP clients and your
              microservice fleet. It identifies connections, manages their lifecycle,
              and routes them to gRPC upstream peers -- so your monolith
              can finally scale out.
            </p>
            <div className="landing-hero__buttons">
              <Link className="button button--primary button--lg" to="/docs/getting-started/installation">
                Get Started
              </Link>
              <Link className="button button--outline button--lg" to="/docs/architecture/overview">
                Architecture
              </Link>
            </div>
          </div>
          <div className="landing-hero__terminal">
            <div className="terminal">
              <div className="terminal__header">
                <span className="terminal__dot terminal__dot--red" />
                <span className="terminal__dot terminal__dot--yellow" />
                <span className="terminal__dot terminal__dot--green" />
                <span className="terminal__title">terminal</span>
              </div>
              <div className="terminal__body">
                <code>
                  <span className="terminal__prompt">$</span> nc 127.0.0.1 7999{'\n'}
                  <span className="terminal__muted">Connected to PersistentParadoxPlex</span>{'\n'}
                  {'\n'}
                  <span className="terminal__amber">TCP</span>  socket a3f8c2 identified{'\n'}
                  <span className="terminal__amber">TCP</span>  socket a3f8c2 assigned UUID{'\n'}
                  <span className="terminal__green">gRPC</span> routed to upstream 127.0.0.1:45888{'\n'}
                  <span className="terminal__green">gRPC</span> upstream ready (5ms){'\n'}
                  <span className="terminal__blue">MGMT</span> management API on :8000{'\n'}
                  {'\n'}
                  <span className="terminal__white">3 upstream peers</span>, <span className="terminal__amber">12 active sockets</span>
                </code>
              </div>
            </div>
          </div>
        </div>
      </div>
    </header>
  );
}

function ProblemSection() {
  return (
    <section className="landing-section landing-section--alt">
      <div className="container">
        <div className="landing-section__header">
          <h2>Your monolith handles TCP connections directly</h2>
          <p>
            Long-lived TCP sockets are identified and managed inside a single app.
            It can't scale, can't hand off connections, and can't leverage
            your microservice infrastructure.
          </p>
        </div>
        <div className="feature-grid">
          <div className="feature-card">
            <h3>Can't transfer sockets</h3>
            <p>TCP connections are bound to the process that accepted them. No way to pass them to another service.</p>
          </div>
          <div className="feature-card">
            <h3>Can't scale out</h3>
            <p>Pure TCP servers don't mix with microservices. Adding instances means losing connection state.</p>
          </div>
          <div className="feature-card">
            <h3>Monolith bottleneck</h3>
            <p>Business logic and networking are coupled in the same app. I/O becomes the bottleneck.</p>
          </div>
        </div>
      </div>
    </section>
  );
}

function FeaturesSection() {
  return (
    <section className="landing-section">
      <div className="container">
        <div className="landing-section__header">
          <h2>What PPlex brings</h2>
          <p>Drop PPlex between your TCP clients and your upstream fleet. It handles the hard parts.</p>
        </div>
        <div className="feature-grid">
          {features.map((feature, i) => (
            <div className="feature-card" key={i}>
              <h3>{feature.title}</h3>
              <p>{feature.description}</p>
            </div>
          ))}
        </div>
      </div>
    </section>
  );
}

function ArchitectureSection() {
  return (
    <section className="landing-section landing-section--alt">
      <div className="container">
        <div className="landing-section__header">
          <h2>Architecture</h2>
          <p>
            Downstream TCP clients connect to PPlex. Each connection is identified, assigned a UUID,
            and routed to an upstream gRPC peer via round-robin. Upstream services stay stateless.
          </p>
        </div>
        <div style={{textAlign: 'center'}}>
          <img
            src="/PersistentParadoxPlex/img/architecture_overview.svg"
            alt="Architecture overview"
            style={{maxWidth: '100%', height: 'auto'}}
          />
        </div>
      </div>
    </section>
  );
}

function ConfigSection() {
  return (
    <section className="landing-section">
      <div className="container">
        <div className="landing-section__split">
          <div className="landing-section__split-text">
            <h2>Simple TOML configuration</h2>
            <p>
              One config file defines the TCP listener, upstream gRPC peers,
              health check intervals, and the management API.
            </p>
            <ul className="landing-checklist">
              <li>TCP listener on any host/port</li>
              <li>Multiple upstream gRPC targets</li>
              <li>Configurable health and readiness timeouts</li>
              <li>HTTP management server with optional TLS</li>
            </ul>
          </div>
          <div className="landing-section__split-code">
            <CodeBlock language="toml" title="config.toml">{configExample}</CodeBlock>
          </div>
        </div>
      </div>
    </section>
  );
}

function DockerSection() {
  return (
    <section className="landing-section landing-section--alt">
      <div className="container">
        <div className="landing-section__split landing-section__split--reverse">
          <div className="landing-section__split-text">
            <h2>Run anywhere</h2>
            <p>
              Pre-built binaries for Linux, macOS, and Windows. Docker image for containerized
              deployments. Homebrew tap for quick local installs.
            </p>
            <ul className="landing-checklist">
              <li>Homebrew: brew tap tanguc/tap && brew install persistent_paradox_plex</li>
              <li>Docker: docker run -p 7999:7999 -p 8000:8000</li>
              <li>Pre-built binaries on GitHub Releases</li>
              <li>From source: cargo install --path .</li>
            </ul>
          </div>
          <div className="landing-section__split-code">
            <CodeBlock language="bash" title="Quick install">{`# homebrew
brew tap tanguc/tap
brew install persistent_paradox_plex

# docker
docker run -p 7999:7999 -p 8000:8000 tanguc/pplex:latest

# from source
git clone https://github.com/tanguc/PersistentParadoxPlex
cd PersistentParadoxPlex
cargo build --release`}</CodeBlock>
          </div>
        </div>
      </div>
    </section>
  );
}

function CTASection() {
  return (
    <section className="landing-cta">
      <div className="container">
        <h2>Decouple your TCP sockets from your monolith</h2>
        <p>Install in seconds. Connect your first TCP client. Route to gRPC upstream.</p>
        <div className="landing-hero__buttons">
          <Link className="button button--primary button--lg" to="/docs/getting-started/installation">
            Get Started
          </Link>
          <Link className="button button--outline button--lg" href="https://github.com/tanguc/PersistentParadoxPlex">
            View on GitHub
          </Link>
        </div>
      </div>
    </section>
  );
}

export default function Home() {
  const { siteConfig } = useDocusaurusContext();

  return (
    <Layout title={siteConfig.title} description={siteConfig.tagline}>
      <HeroSection />
      <main>
        <ProblemSection />
        <FeaturesSection />
        <ArchitectureSection />
        <ConfigSection />
        <DockerSection />
        <CTASection />
      </main>
    </Layout>
  );
}
