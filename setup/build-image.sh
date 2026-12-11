#!/usr/bin/env bash
# Builds a linux/arm64 image natively on the cluster's Graviton infra nodes (BuildKit through the
# buildx kubernetes driver, so no emulation is needed) and pushes it to ECR.
# Prints the image reference pinned by digest on stdout.
# Usage: build-image.sh <ecr-repository-url> <context-dir> [extra docker buildx build args...]
set -euo pipefail
REPO="${1:?usage: build-image.sh <ecr-repository-url> <context-dir> [args...]}"
CTX="${2:?context dir}"
shift 2
REGISTRY="${REPO%%/*}"
REGION="$(echo "$REGISTRY" | cut -d. -f4)"
BUILDER=bench-arm64

aws ecr get-login-password --region "$REGION" | docker login --username AWS --password-stdin "$REGISTRY" >/dev/null 2>&1
if ! docker buildx inspect "$BUILDER" >/dev/null 2>&1; then
  docker buildx create --name "$BUILDER" --driver kubernetes --platform linux/arm64 \
    --driver-opt namespace=buildkit --driver-opt replicas=1 \
    --driver-opt nodeselector=bench/pool=infra \
    --driver-opt requests.cpu=4 --driver-opt requests.memory=8Gi --driver-opt limits.memory=8Gi >&2
fi
docker buildx inspect "$BUILDER" --bootstrap >/dev/null

tag="$(date -u +%Y%m%d-%H%M%S)"
meta="$(mktemp)"
trap 'rm -f "$meta"' EXIT
docker buildx build --builder "$BUILDER" --platform linux/arm64 --provenance=false \
  -t "$REPO:$tag" --push --metadata-file "$meta" "$@" "$CTX" >&2
echo "$REPO@$(jq -r '."containerimage.digest"' "$meta")"
