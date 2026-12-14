# Moostack

Moostack is an open-source, self-hostable platform that lets you deploy and run applications on your own servers in minutes.

It combines the CLI simplicity of Kamal, the web UI experience of Coolify (built-in console today, full UI in progress), and the orchestration and cluster management of Kubernetes. 

It is designed with security and developer experience in mind, and optimized to run on a single VPS.

<!-- demo:start -->
![mooctl creating a cluster, deploying an app and adding a server, in a terminal](.github/demo.gif)
<!-- demo:end -->

## Why Moostack

Existing self-hosting solutions ask you to choose between three trade-offs:

- **Web panels over SSH** (Coolify, Dokploy, CapRover) are quick to click through, but keep infrastructure state in a server-side database, expose a public panel holding root SSH keys or `/var/run/docker.sock`, and hit limits on multi-node networking or zero-downtime multi-container deploys.
- **Stateless SSH and single-host CLIs** (Kamal, Dokku) stay lean and avoid web panels, but leave you without a cluster scheduler, cross-node overlay network, desired-state reconciliation, or built-in encrypted Git secrets.
- **Raw Kubernetes** solves the runtime and lock-in, but demands hundreds of lines of YAML across half a dozen subsystems, extra tuning to fit a small VPS, and careful hardening of its defaults.

With Moostack, you do not have to wire up five separate tools just to ship an app. Secrets, a private container registry, TLS, routing, and multi-node networking work out of the box with `mooctl` and a single `deploy.yaml`. Your cluster and app state live in Git instead of a single server-side database, so changes are reviewable and the whole setup can be reproduced if a server dies.

Running real Kubernetes (`k3s`) underneath gives you multi-node scheduling, zero-downtime rolling deploys, and every new capability from the industry-leading orchestrator without waiting on a custom one. If you ever outgrow Moostack, your apps are already standard Kubernetes resources, so you can export manifests and move to any Kubernetes cluster.

## Get started in minutes

### Prerequisites

You need a Linux server with root SSH access (2 GB+ RAM), and Docker installed locally to build images.

### 1. Install `mooctl`

```sh
curl -fsSL https://raw.githubusercontent.com/moostackhq/moostack/main/install.sh | sh
```

### 2. Initialize a cluster and add your first server

```sh
mooctl cluster init cluster1
mooctl cluster node-add root@1.2.3.4
```

Point your app's domain to the server's IP.

### 3. Create a `deploy.yaml`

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

### 4. Deploy

```sh
mooctl deploy
```

## Status

Moostack is under active development. The CLI (`mooctl`) works today, and the built-in web console is read-only (status and logs). A full web UI is in progress.

## Contributing

We welcome contributions. For more information, check out the [Contributing Guide](CONTRIBUTING.md).

## License

[Apache-2.0](LICENSE)
