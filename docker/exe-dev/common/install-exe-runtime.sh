#!/usr/bin/env bash
set -euxo pipefail

: "${FX_VERSION:?FX_VERSION is required}"
: "${FX_SHA256_AMD64:?FX_SHA256_AMD64 is required}"
: "${FX_SHA256_ARM64:?FX_SHA256_ARM64 is required}"
: "${BUN_VERSION:?BUN_VERSION is required}"
: "${BUN_SHA256_AMD64:?BUN_SHA256_AMD64 is required}"
: "${BUN_SHA256_ARM64:?BUN_SHA256_ARM64 is required}"
: "${HERDR_VERSION:?HERDR_VERSION is required}"
: "${HERDR_SHA256_AMD64:?HERDR_SHA256_AMD64 is required}"
: "${HERDR_SHA256_ARM64:?HERDR_SHA256_ARM64 is required}"
: "${COLLIE_VERSION:?COLLIE_VERSION is required}"
: "${COLLIE_COMMIT:?COLLIE_COMMIT is required}"

export DEBIAN_FRONTEND=noninteractive

apt-get update
apt-get -y \
  -o Dpkg::Options::=--force-confold \
  -o Dpkg::Options::=--force-confdef \
  dist-upgrade
apt-get install -y --no-install-recommends \
  ca-certificates \
  curl \
  dbus-user-session \
  file \
  git \
  iproute2 \
  iputils-ping \
  jq \
  less \
  libcap2-bin \
  lsof \
  netcat-openbsd \
  nftables \
  openssh-client \
  openssh-server \
  procps \
  psmisc \
  ripgrep \
  rsync \
  sudo \
  systemd \
  systemd-sysv \
  unzip \
  vim-tiny

# exe.dev does not provide a private VM network. Keep Tailscale available for
# the raw celld peer and NATS TCP paths, but leave enrollment to the setup
# script so an auth key is never baked into an image.
curl -fsSL --retry 5 --retry-delay 2 \
  https://pkgs.tailscale.com/stable/ubuntu/noble.noarmor.gpg \
  -o /usr/share/keyrings/tailscale-archive-keyring.gpg
curl -fsSL --retry 5 --retry-delay 2 \
  https://pkgs.tailscale.com/stable/ubuntu/noble.tailscale-keyring.list \
  -o /etc/apt/sources.list.d/tailscale.list
apt-get update
apt-get install -y --no-install-recommends tailscale

runtime_arch="${TARGETARCH:-$(dpkg --print-architecture)}"
case "${runtime_arch}" in
  amd64)
    fx_arch=x86_64
    fx_sha256="${FX_SHA256_AMD64}"
    bun_arch=x64
    bun_sha256="${BUN_SHA256_AMD64}"
    herdr_arch=x86_64
    herdr_sha256="${HERDR_SHA256_AMD64}"
    ;;
  arm64)
    fx_arch=aarch64
    fx_sha256="${FX_SHA256_ARM64}"
    bun_arch=aarch64
    bun_sha256="${BUN_SHA256_ARM64}"
    herdr_arch=aarch64
    herdr_sha256="${HERDR_SHA256_ARM64}"
    ;;
  *)
    printf 'unsupported image architecture: %s\n' "${runtime_arch}" >&2
    exit 1
    ;;
esac

runtime_tmp_dir="$(mktemp -d /tmp/exe-runtime-install.XXXXXX)"
trap 'rm -rf "${runtime_tmp_dir}"' EXIT

fx_archive="fx-linux-${fx_arch}.tar.gz"
curl -fsSL --retry 5 --retry-delay 2 \
  "https://releases.fx.sh/v${FX_VERSION}/${fx_archive}" \
  -o "${runtime_tmp_dir}/${fx_archive}"
printf '%s  %s\n' "${fx_sha256}" "${runtime_tmp_dir}/${fx_archive}" | sha256sum --check -
tar -xzf "${runtime_tmp_dir}/${fx_archive}" -C "${runtime_tmp_dir}"
install -m 0755 "${runtime_tmp_dir}/fx" /usr/local/bin/fx
install -d -m 0755 /usr/local/share/fx /usr/local/share/licenses/fx
printf '%s\n' "${FX_VERSION}" > /usr/local/share/fx/VERSION
printf '%s  %s\n' "${fx_sha256}" "${fx_archive}" > /usr/local/share/fx/ARTIFACT-SHA256SUM
curl -fsSL --retry 5 --retry-delay 2 \
  "https://raw.githubusercontent.com/vercel-labs/fx/v${FX_VERSION}/LICENSE" \
  -o /usr/local/share/licenses/fx/LICENSE
/usr/local/bin/fx --version

bun_archive="bun-linux-${bun_arch}.zip"
curl -fsSL --retry 5 --retry-delay 2 \
  "https://github.com/oven-sh/bun/releases/download/bun-v${BUN_VERSION}/${bun_archive}" \
  -o "${runtime_tmp_dir}/${bun_archive}"
printf '%s  %s\n' "${bun_sha256}" "${runtime_tmp_dir}/${bun_archive}" | sha256sum --check -
unzip -q "${runtime_tmp_dir}/${bun_archive}" -d "${runtime_tmp_dir}"
install -m 0755 "${runtime_tmp_dir}/bun-linux-${bun_arch}/bun" /usr/local/bin/bun
ln -s bun /usr/local/bin/bunx
install -d -m 0755 /usr/local/share/bun /usr/local/share/licenses/bun
printf '%s\n' "${BUN_VERSION}" > /usr/local/share/bun/VERSION
printf '%s  %s\n' "${bun_sha256}" "${bun_archive}" > /usr/local/share/bun/ARTIFACT-SHA256SUM
curl -fsSL --retry 5 --retry-delay 2 \
  "https://raw.githubusercontent.com/oven-sh/bun/bun-v${BUN_VERSION}/LICENSE.md" \
  -o /usr/local/share/licenses/bun/LICENSE.md
test "$(/usr/local/bin/bun --version)" = "${BUN_VERSION}"

herdr_asset="herdr-linux-${herdr_arch}"
curl -fsSL --retry 5 --retry-delay 2 \
  "https://github.com/herdrdev/herdr/releases/download/v${HERDR_VERSION}/${herdr_asset}" \
  -o "${runtime_tmp_dir}/${herdr_asset}"
printf '%s  %s\n' "${herdr_sha256}" "${runtime_tmp_dir}/${herdr_asset}" | sha256sum --check -
install -m 0755 "${runtime_tmp_dir}/${herdr_asset}" /usr/local/bin/herdr
install -d -m 0755 /usr/local/share/herdr /usr/local/share/licenses/herdr
printf '%s\n' "${HERDR_VERSION}" > /usr/local/share/herdr/VERSION
printf '%s  %s\n' "${herdr_sha256}" "${herdr_asset}" > /usr/local/share/herdr/ARTIFACT-SHA256SUM
curl -fsSL --retry 5 --retry-delay 2 \
  "https://raw.githubusercontent.com/herdrdev/herdr/v${HERDR_VERSION}/LICENSE" \
  -o /usr/local/share/licenses/herdr/LICENSE
test "$(/usr/local/bin/herdr --version)" = "herdr ${HERDR_VERSION}"

# ubuntu:24.04 currently supplies the UID/GID 1000 ubuntu account. Keep the
# exeuntu account contract while remaining robust if Canonical changes that
# detail in a later base-image rebuild.
if id ubuntu >/dev/null 2>&1; then
  usermod -l exedev -c 'exe.dev user' ubuntu
  if getent group ubuntu >/dev/null; then
    groupmod -n exedev ubuntu
  fi
  if [[ -d /home/ubuntu ]]; then
    mv /home/ubuntu /home/exedev
  else
    install -d -m 0750 /home/exedev
  fi
  usermod -d /home/exedev exedev
else
  if ! getent group exedev >/dev/null; then
    groupadd --gid 1000 exedev
  fi
  useradd --uid 1000 --gid exedev --create-home --home-dir /home/exedev \
    --shell /bin/bash --comment 'exe.dev user' exedev
fi
usermod -aG sudo exedev

install -d -m 0750 -o exedev -g exedev /home/exedev
touch /home/exedev/.bashrc /home/exedev/.profile /home/exedev/.hushlogin
if ! grep -qF '/home/exedev/.local/bin' /home/exedev/.bashrc; then
  printf '\nexport PATH="/home/exedev/.local/bin:$PATH"\n' >> /home/exedev/.bashrc
fi
if ! grep -qF 'XDG_RUNTIME_DIR=/run/user/$(id -u)' /home/exedev/.bashrc; then
  printf 'export XDG_RUNTIME_DIR=/run/user/$(id -u)\n' >> /home/exedev/.bashrc
fi
if ! grep -qF 'XDG_RUNTIME_DIR=/run/user/$(id -u)' /home/exedev/.profile; then
  printf 'export XDG_RUNTIME_DIR=/run/user/$(id -u)\n' >> /home/exedev/.profile
fi
chown exedev:exedev /home/exedev/.bashrc /home/exedev/.profile /home/exedev/.hushlogin

install -d -m 0755 /etc/sudoers.d /var/lib/systemd/linger /var/log/journal
printf 'exedev ALL=(ALL) NOPASSWD:ALL\nDefaults:exedev verifypw=any\n' \
  > /etc/sudoers.d/90-exedev
chmod 0440 /etc/sudoers.d/90-exedev
touch /var/lib/systemd/linger/exedev
git config --system init.defaultBranch main

# Install Collie as a managed, enabled Herdr plugin for the login user. The
# plugin build produces its static UI, but its remote-control bridge is not
# started in the image: operators must configure its tailnet access first.
collie_build_socket=/home/exedev/.config/herdr/build.sock
runuser -u exedev -- env \
  HOME=/home/exedev \
  USER=exedev \
  LOGNAME=exedev \
  HERDR_SOCKET_PATH="${collie_build_socket}" \
  PATH=/usr/local/sbin:/usr/local/bin:/usr/sbin:/usr/bin:/sbin:/bin \
  /usr/local/bin/herdr plugin install AltanS/collie \
  --ref "${COLLIE_COMMIT}" \
  --yes

collie_registry=/home/exedev/.config/herdr/plugins.json
jq -e \
  --arg version "${COLLIE_VERSION}" \
  --arg commit "${COLLIE_COMMIT}" \
  '.[] | select(.plugin_id == "herdr.collie") |
    .version == $version and
    .source.resolved_commit == $commit and
    .enabled == true' \
  "${collie_registry}"
collie_plugin_root="$(jq -er \
  '.[] | select(.plugin_id == "herdr.collie") | .plugin_root' \
  "${collie_registry}")"
case "${collie_plugin_root}" in
  /home/exedev/.config/herdr/plugins/github/herdr.collie-*) ;;
  *) printf 'unexpected Collie plugin path: %s\n' "${collie_plugin_root}" >&2; exit 1 ;;
esac
test "$(runuser -u exedev -- git -C "${collie_plugin_root}" rev-parse HEAD)" = "${COLLIE_COMMIT}"
test -f "${collie_plugin_root}/web/dist/index.html"

# The prebuilt web app does not need its frontend/typecheck dependencies at
# runtime. Keep only Collie's production dependencies (including optional
# Web Push support) and discard Bun's download cache.
for collie_prune_dir in \
  "${collie_plugin_root}/node_modules" \
  "${collie_plugin_root}/web/node_modules" \
  /home/exedev/.bun/install/cache; do
  if [[ -d "${collie_prune_dir}" ]]; then
    find "${collie_prune_dir}" -depth -delete
  fi
done
runuser -u exedev -- env \
  HOME=/home/exedev \
  USER=exedev \
  LOGNAME=exedev \
  PATH=/usr/local/sbin:/usr/local/bin:/usr/sbin:/usr/bin:/sbin:/bin \
  bash -c 'cd "$1"; exec /usr/local/bin/bun install --production --frozen-lockfile' \
  bash "${collie_plugin_root}"
if [[ -d /home/exedev/.bun/install/cache ]]; then
  find /home/exedev/.bun/install/cache -depth -delete
fi

install -d -m 0755 /usr/local/share/collie /usr/local/share/licenses/collie
printf '%s\n' "${COLLIE_VERSION}" > /usr/local/share/collie/VERSION
printf '%s\n' "${COLLIE_COMMIT}" > /usr/local/share/collie/COMMIT
install -m 0644 "${collie_plugin_root}/LICENSE" /usr/local/share/licenses/collie/LICENSE
chown -R exedev:exedev /home/exedev/.config/herdr /home/exedev/.bun

# Match exeuntu's persistent-root contract so a larger exe.dev disk is grown
# on first boot rather than leaving capacity outside the filesystem.
printf '/dev/vda / ext4 defaults,x-systemd.growfs 0 1\n' > /etc/fstab

# Do not clone per-image host identity into every VM.
rm -f /etc/ssh/ssh_host_*_key /etc/ssh/ssh_host_*_key.pub
setcap cap_net_raw=+ep /usr/bin/ping || true

# The exe.dev VM supplies networking, mounts, login, and device management.
# Mask the corresponding guest units, following exeuntu's systemd contract.
systemctl mask -- \
  apt-daily.service \
  apt-daily.timer \
  apt-daily-upgrade.service \
  apt-daily-upgrade.timer \
  console-getty.service \
  getty.target \
  ssh.service \
  ssh.socket \
  systemd-random-seed.service \
  systemd-remount-fs.service \
  systemd-resolved.service \
  systemd-udev-settle.service \
  systemd-udev-trigger.service \
  systemd-udevd-control.socket \
  systemd-udevd-kernel.socket \
  systemd-udevd.service \
  unattended-upgrades.service \
  update-notifier-download.timer \
  update-notifier-motd.timer
systemctl disable tailscaled.service >/dev/null 2>&1 || true
systemctl set-default multi-user.target

# Ubuntu's container policy prevents daemon startup during builds. It must not
# remain in the VM image, where systemd is PID 1.
rm -f /usr/sbin/policy-rc.d
apt-get purge -y unzip
apt-get clean
rm -rf /var/lib/apt/lists/* "${runtime_tmp_dir}"
trap - EXIT
