#!/usr/bin/env bash

# exe.dev's init detector recognizes this file by its installed name, `init`.
# The wrapper mirrors exeuntu's cgroup/systemd preparation while keeping the
# role images independent from its developer workstation package set.
if [[ $$ -ne 1 ]]; then
  printf 'init-wrapper must run as PID 1\n' >&2
  exit 1
fi

mkdir -p /run/systemd
if [[ ! -f /sys/fs/cgroup/cgroup.controllers ]]; then
  mount -t cgroup2 none /sys/fs/cgroup
fi

if [[ -w /proc/sys/net/ipv4/ip_unprivileged_port_start ]]; then
  printf '0\n' > /proc/sys/net/ipv4/ip_unprivileged_port_start
fi
if [[ -w /proc/sys/net/ipv6/ip_unprivileged_port_start ]]; then
  printf '0\n' > /proc/sys/net/ipv6/ip_unprivileged_port_start
fi

# Kata-based local runners can mount this read-only; exeuntu remounts it so
# system services can apply their documented kernel settings.
mount -o remount,rw /proc/sys || true

exec /sbin/init --log-target=console --show-status=true
