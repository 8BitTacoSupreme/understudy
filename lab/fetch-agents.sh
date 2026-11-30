#!/usr/bin/env bash
# Download the Prometheus JMX exporter javaagent used by the lab brokers, and verify it
# against a checksum pinned in this file (not one fetched alongside the jar, which would
# prove nothing).
#
# usage: bash lab/fetch-agents.sh      -> lab/agents/jmx_prometheus_javaagent.jar
set -euo pipefail

JMX_VERSION=1.7.0
# From https://github.com/prometheus/jmx_exporter/releases/download/1.7.0/jmx_prometheus_javaagent-1.7.0.jar.sha256
# (fetched 2026-11-28). Bump both lines together.
JMX_SHA256=0ad843261c567d1924a017d542e14c40f2afff523d940c25ee000742fde4b3a9

here=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd -P)
dest="$here/agents/jmx_prometheus_javaagent.jar"
url="https://github.com/prometheus/jmx_exporter/releases/download/${JMX_VERSION}/jmx_prometheus_javaagent-${JMX_VERSION}.jar"

sha256() { if command -v sha256sum >/dev/null; then sha256sum "$1"; else shasum -a 256 "$1"; fi | awk '{print $1}'; }

mkdir -p "$here/agents"
if [ -f "$dest" ] && [ "$(sha256 "$dest")" = "$JMX_SHA256" ]; then
  echo "ok: $dest already present and verified (jmx_exporter $JMX_VERSION)"
  exit 0
fi

echo "+ curl -fL $url"
# Not mktemp: it creates files 0600, and a broker container's user (a different uid on a
# Linux host) then can't read the jar through the bind mount. curl creates the file with
# the normal umask (0644).
tmp="$here/agents/.jar.$$"
trap 'rm -f "$tmp"' EXIT
curl -fsSL "$url" -o "$tmp"
got=$(sha256 "$tmp")
if [ "$got" != "$JMX_SHA256" ]; then
  echo "FAIL: checksum mismatch for $url" >&2
  echo "  want $JMX_SHA256" >&2
  echo "  got  $got" >&2
  exit 1
fi
mv "$tmp" "$dest"
trap - EXIT
echo "ok: $dest verified (sha256 $got)"
