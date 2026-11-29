#!/usr/bin/env bash
# Run `understudy run` in a container on the Docker VM, next to the generator.
#
#   bash scripts/observe.sh --test tests/m1-datagen.yaml --target targets/local.yaml
#   UNDERSTUDY_LINODE_HOST=203.0.113.7 UNDERSTUDY_DOCKER_NETWORK=bridge \
#     bash scripts/observe.sh --test tests/m1-datagen.yaml --target targets/linode.yaml
#
# Why a container: Connect stamps CreateTime with the Docker VM's clock, and Docker
# Desktop's VM clock is not the macOS clock. In the VM, the observer reads the same kernel
# clock as the generator, so E2E has no skew (ADR-0003). --uts=host gives it the VM's
# hostname, so preflight can see that it shares the host with the broker (ADR-0002).
#
# UNDERSTUDY_* variables are passed into the container for target interpolation. Results land in
# ./results/ as usual. Exit codes are understudy's.
set -euo pipefail

repo=$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd -P)
cd "$repo"

case "$(docker info -f '{{.Architecture}}')" in
  aarch64|arm64) goarch=arm64 ;;
  x86_64|amd64) goarch=amd64 ;;
  s390x) goarch=s390x ;;
  *) echo "FAIL: unsupported Docker architecture $(docker info -f '{{.Architecture}}')" >&2; exit 1 ;;
esac
bin=dist/understudy-linux-$goarch
echo "+ CGO_ENABLED=0 GOOS=linux GOARCH=$goarch go build -trimpath -o $bin ./cmd/understudy"
CGO_ENABLED=0 GOOS=linux GOARCH=$goarch go build -trimpath -o "$bin" ./cmd/understudy
echo "+ docker build -t understudy:dev --build-arg BIN=$bin ."
docker build -q -t understudy:dev --build-arg BIN="$bin" . >/dev/null

envs=()
while IFS= read -r name; do envs+=(-e "$name"); done < <(env | sed -n 's/^\(UNDERSTUDY_[A-Za-z0-9_]*\)=.*/\1/p')
net=${UNDERSTUDY_DOCKER_NETWORK:-understudy-aio}
echo "+ docker run --rm --init --uts=host --network $net ${envs[*]:-} -v $repo:/work -w /work understudy:dev run $*"
exec docker run --rm --init --uts=host --network "$net" ${envs[@]+"${envs[@]}"} \
  --user "$(id -u):$(id -g)" -v "$repo":/work -w /work understudy:dev run "$@"
