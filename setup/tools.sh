#!/usr/bin/env bash
# Installs the pinned command-line tools used by the setup scripts into ~/.local/bin (no sudo).
# Every download is checked against the checksum the project publishes next to it.
# Usage: bash setup/tools.sh            (Linux, amd64 or arm64)
set -euo pipefail

KUBECTL=1.37.1
HELM=3.22.1
TERRAFORM=1.16.7
JQ=1.8.2

BIN="${HOME}/.local/bin"
mkdir -p "$BIN"
case "$(uname -m)" in
  x86_64) ARCH=amd64 ;;
  aarch64 | arm64) ARCH=arm64 ;;
  *) echo "unsupported architecture $(uname -m)" >&2; exit 1 ;;
esac
TMP="$(mktemp -d)"
trap 'rm -rf "$TMP"' EXIT

fetch() { curl -fsSL --retry 3 -o "$2" "$1"; }
check() { # check <file> <expected sha256>
  echo "$2  $1" | sha256sum -c --quiet - || { echo "checksum mismatch for $1" >&2; exit 1; }
}

# kubectl
fetch "https://dl.k8s.io/release/v${KUBECTL}/bin/linux/${ARCH}/kubectl" "$TMP/kubectl"
fetch "https://dl.k8s.io/release/v${KUBECTL}/bin/linux/${ARCH}/kubectl.sha256" "$TMP/kubectl.sha256"
check "$TMP/kubectl" "$(cat "$TMP/kubectl.sha256")"
install -m 0755 "$TMP/kubectl" "$BIN/kubectl"

# helm
fetch "https://get.helm.sh/helm-v${HELM}-linux-${ARCH}.tar.gz" "$TMP/helm.tgz"
fetch "https://get.helm.sh/helm-v${HELM}-linux-${ARCH}.tar.gz.sha256sum" "$TMP/helm.sha"
check "$TMP/helm.tgz" "$(cut -d' ' -f1 "$TMP/helm.sha")"
tar -xzf "$TMP/helm.tgz" -C "$TMP" "linux-${ARCH}/helm"
install -m 0755 "$TMP/linux-${ARCH}/helm" "$BIN/helm"

# terraform
fetch "https://releases.hashicorp.com/terraform/${TERRAFORM}/terraform_${TERRAFORM}_linux_${ARCH}.zip" "$TMP/tf.zip"
fetch "https://releases.hashicorp.com/terraform/${TERRAFORM}/terraform_${TERRAFORM}_SHA256SUMS" "$TMP/tf.sums"
check "$TMP/tf.zip" "$(grep "_linux_${ARCH}.zip" "$TMP/tf.sums" | cut -d' ' -f1)"
unzip -q -o "$TMP/tf.zip" terraform -d "$TMP"
install -m 0755 "$TMP/terraform" "$BIN/terraform"

# jq
fetch "https://github.com/jqlang/jq/releases/download/jq-${JQ}/jq-linux-${ARCH}" "$TMP/jq"
fetch "https://github.com/jqlang/jq/releases/download/jq-${JQ}/sha256sum.txt" "$TMP/jq.sums"
check "$TMP/jq" "$(grep " jq-linux-${ARCH}\$" "$TMP/jq.sums" | cut -d' ' -f1)"
install -m 0755 "$TMP/jq" "$BIN/jq"

"$BIN/kubectl" version --client=true | head -1
"$BIN/helm" version --short
"$BIN/terraform" version | head -1
"$BIN/jq" --version
