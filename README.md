# Moostack

Moostack is an open-source, self-hostable platform that lets you deploy and run applications on your own servers in minutes.

It uses Kubernetes (k3s) underneath, which enables:

- **Multi-node clusters**: start with one server and add more as you need more resources.
- **Zero-downtime rolling deploys**: new replicas start and pass readiness checks before taking traffic, old ones finish active requests before stopping, and a failed deploy leaves the previous version running.
- **Replicas and self-healing**: run multiple replicas across nodes, restart crashed containers automatically.
- **No proprietary orchestrator**: standard Kubernetes underneath, so you aren't locked into a custom orchestrator.

It also hides the Kubernetes complexity: you don't write manifests or Helm charts, and k3s is tuned to run on a single 2 GB VM.

See it in action:

<!-- demo:start -->
![mooctl creating a cluster, deploying an app and adding a server, in a terminal](.github/demo.gif)
<!-- demo:end -->

## Get started in minutes

## Prerequisites

You need a Linux server with root SSH access (2 GB+ RAM), and Docker installed locally to build images.

### 1. To get started, install the `mooctl` CLI on your machine:

```sh
curl -fsSL https://raw.githubusercontent.com/moostackhq/moostack/main/install.sh | sh
```

### 2. Initialize a cluster and add your first server:

```sh
mooctl cluster init cluster1
mooctl cluster node-add root@1.2.3.4
```

Point your app's domain to the server's IP.

Create a deploy.yaml:

```yaml
project: demo
environment: production
name: web

proxy:
  site:
    host: demo.yourdomain.com
    to: web

containers:
  web:
    build: .
    port: 8080
    healthcheck: /healthz
    env:
      PUBLIC_URL: https://${proxy.site.host}
```

Then deploy:

```sh
mooctl deploy
```

## Status

Moostack is under active development. The CLI (`mooctl`) works today, and the built-in web console is read-only (status and logs). A full web UI is in progress.

## Contributing

We welcome contributions. For more information, check out the [Contributing Guide](CONTRIBUTING.md).

## License

[Apache-2.0](LICENSE)
