# Lean exe.dev fleet images

These Dockerfiles produce two separate exe.dev VM roles:

- `Dockerfile.celld` runs a celld execution node and exposes only the public
  Worker listener on port 8080.
- `Dockerfile.nats` runs one stateful NATS JetStream server. It deliberately
  declares no `EXPOSE` port because the exe.dev HTTPS proxy is not a transport
  for NATS client or route TCP traffic.

The architecture plans recommend dedicated celld and NATS machines, so there
is no combined role image. Build more instances of the same role image with
node-specific first-boot configuration.

## What remains from exeuntu

The runtime contract is adapted from
[`aaronS7/exeuntu`](https://github.com/aaronS7/exeuntu) at commit
`8862fa67ac129c59b4bd721964a525a1f827ed93`. See `NOTICE` for attribution.
The images retain the pieces needed by an exe.dev VM: Ubuntu 24.04, systemd as
PID 1, the `exedev` UID/GID 1000 login contract, the documented
`/exe.dev/setup` first-boot service, persistent journaling, Tailscale for an
encrypted cross-VM overlay, basic operational tools, and
`exe.dev/login-user=exedev`.

They install the operator-side agent runtime shared by both fleet roles:

- [fx](https://fx.sh/) 0.0.4
- [Bun](https://bun.sh/) 1.3.14
- [Herdr](https://herdr.dev/) 0.8.2
- the [Collie](https://github.com/AltanS/collie) Herdr plugin 0.32.0 at
  commit `c345ccdfbc55d974dc08ed0dc6c95cabacd280b1`

The fx, Bun, and Herdr x86-64 and ARM64 artifacts have separate pinned SHA-256
checksums. Collie is fetched at the exact commit, built during the image build,
registered as an enabled plugin for `exedev`, and pruned back to its generated
web bundle plus production dependencies. Its bridge is deliberately not
started or exposed by the image.

They omit exeuntu's Chrome, nginx, Docker-in-Docker, Go, Python/pipx, build
toolchain in the final image, media/GUI packages, database CLIs, monitoring
TUIs, and the Claude, Codex, Pi, and Shelley installs. The celld Rust toolchain
exists only in its build stage.

## Build

Build from a clean, immutable celld checkout. The celld image requires its
source version, full commit ID, and commit timestamp so every fleet node can
report the same provenance. For example:

```bash
celld_version="$(sed -n 's/^version = "\([^"]*\)"$/\1/p' crates/celld/Cargo.toml | head -1)"
celld_commit="$(git rev-parse HEAD)"
celld_epoch="$(git show -s --format=%ct HEAD)"

docker buildx build \
  --platform linux/amd64 \
  --file docker/exe-dev/Dockerfile.celld \
  --build-arg "CELLD_VERSION=${celld_version}" \
  --build-arg "CELLD_COMMIT=${celld_commit}" \
  --build-arg "CELLD_BUILD_EPOCH=${celld_epoch}" \
  --tag ghcr.io/ORG/celld-exe:"${celld_commit}" \
  --push \
  .
```

The NATS defaults match the plan's verified server version and add a pinned
operator CLI:

- nats-server 2.14.4
- nats CLI 0.4.0

Both release archives are SHA-256 checked for x86-64 and ARM64 during build.

```bash
docker buildx build \
  --platform linux/amd64 \
  --file docker/exe-dev/Dockerfile.nats \
  --tag ghcr.io/ORG/nats-exe:2.14.4 \
  --push \
  .
```

## Automated GHCR publishing

`.github/workflows/exe-dev-images.yml` builds both roles on native x86-64 and
ARM64 GitHub-hosted runners. Pull requests build both architectures without
publishing. Pushes to `main` or `codex/**` branches, `v*` tags, and manual
workflow runs publish multi-architecture images to the triggering repository
owner's namespace:

- `ghcr.io/OWNER/celld-exe`
- `ghcr.io/OWNER/nats-exe`

The workflow lowercases `OWNER` for the OCI image name, authenticates with the
repository-scoped `GITHUB_TOKEN`, publishes immutable full-commit `sha-*` tags,
and adds branch, semantic-version, and `latest` tags when applicable. Each
architecture includes BuildKit provenance and an SBOM. GHCR package visibility
is controlled separately in the package settings.

Use immutable registry tags or digests when creating fleet VMs. For a private
registry, follow the documented exe.dev registry-auth flow.

Herdr, Collie, and Bun are part of the immutable image toolchain. Upgrade their
pinned Docker build arguments and rebuild the fleet image instead of using
in-place self-update commands on individual nodes.

## Create the VMs

These are ordinary documented custom images:

```bash
ssh exe.dev new \
  --name celld-01 \
  --image ghcr.io/ORG/celld-exe:IMMUTABLE_TAG \
  --cpu 4 \
  --memory 8GB \
  --disk 40GB \
  --tag production,celld

ssh exe.dev new \
  --name nats-01 \
  --image ghcr.io/ORG/nats-exe:2.14.4 \
  --cpu 4 \
  --memory 8GB \
  --disk 200GB \
  --tag production,nats
```

Sizes are examples, not capacity claims. The HTML plans require measurements,
failure headroom, and explicit disk accounting before production rollout.

## First boot and role configuration

Both role services are enabled but guarded by `ConditionPathExists`, so an
unconfigured VM stays safely inactive rather than listening with defaults.
Use a restricted `/exe.dev/setup` script or another secret-delivery flow to:

1. Enroll the VM in Tailscale (or replace it with another encrypted overlay).
2. Install node-specific configuration and credentials with the ownership and
   modes shown below.
3. Validate the role and start its service.

The shared operator tooling can be checked without starting Herdr or Collie:

```bash
fx --version
bun --version
herdr --version
herdr plugin list
```

For a celld node:

```bash
sudo install -o root -g celld -m 0640 \
  /etc/celld/celld.env.example /etc/celld/celld.env
sudoedit /etc/celld/celld.env
sudo systemctl start celld
curl --fail http://127.0.0.1:8080/__celld/health
sha256sum --check /usr/local/share/celld/SHA256SUM
```

Replace every example before starting. All celld nodes share the bucket,
deployment, queue namespace, NATS seed set, and replica policy. Each node has a
unique overlay address, `CELLD_ADVERTISE`, local work directory, and runtime
credential identity. The supplied NATS example requires mTLS, so install the
per-node client certificate and key referenced by `celld.env` as well as the
restricted NATS `.creds` file. Keep `/var/lib/celld` persistent. The service
allows 90 seconds for celld's queue grace and ownership drain after SIGTERM.

For a NATS node:

```bash
sudo install -o root -g nats -m 0640 \
  /etc/nats/nats-server.conf.example /etc/nats/nats-server.conf
sudoedit /etc/nats/nats-server.conf
sudo nats-server -t -c /etc/nats/nats-server.conf
sudo systemctl start nats-server
curl --fail 'http://127.0.0.1:8222/healthz?js-enabled-only=true'
sha256sum --check /usr/local/share/nats/BINARY-SHA256SUMS
```

Install the public operator JWT and per-server TLS material under `/etc/nats`;
keep signing keys offline. Every server needs a stable `server_name`, overlay
DNS name, and `/var/lib/nats/jetstream` store. Bind 4222 and 6222 only to the
overlay IP, bind monitoring port 8222 to loopback, and make one membership
change at a time. Start with three dedicated servers and R3 streams as defined
by the NATS pool plan.

Only the celld image advertises an HTTP port, so exe.dev selects 8080 for its
HTTPS proxy. Raw peer traffic on 8081 and NATS traffic on 4222/6222 must use the
encrypted overlay; do not route them through the HTTPS proxy or the HTTPS-only
VM-to-VM integration.

## Opt in to the Collie bridge

Collie can read every Herdr pane and send arbitrary keystrokes as `exedev`, who
has passwordless sudo in the exeuntu login contract. Treat it as remote shell
access. The plugin is installed and enabled, but no Collie service or Tailscale
Serve mapping exists until an operator explicitly starts it.

After enrolling the VM in Tailscale, copy and review Collie's configuration:

```bash
collie_root="$(jq -r \
  '.[] | select(.plugin_id == "herdr.collie") | .plugin_root' \
  ~/.config/herdr/plugins.json)"
collie_config="$(herdr plugin config-dir herdr.collie)"
install -d -m 0700 "${collie_config}"
install -m 0600 "${collie_root}/.env.example" "${collie_config}/.env"
editor "${collie_config}/.env"
```

Set the exact public host and operator identity controls described in Collie's
security documentation, then start and inspect it:

```bash
herdr plugin action invoke start --plugin herdr.collie
herdr plugin action invoke status --plugin herdr.collie
herdr plugin log list --plugin herdr.collie
```

Use tailnet-only `tailscale serve`; never use `tailscale funnel` for Collie and
do not publish its terminal-control surface through the public exe.dev HTTPS
proxy. The image intentionally declares no Collie `EXPOSE` port.
