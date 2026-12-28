#!/usr/bin/env bash
# Install pinned, checksum-verified Kubernetes tools into a bin directory.
#   scripts/install_k8s_tools.sh [BIN_DIR] [TOOL...]
#   scripts/install_k8s_tools.sh "$HOME/.local/bin" helm kubeconform kind kubectl
# One place for the versions CI uses. Every download is checked against the
# checksum its project publishes; a mismatch stops the script.
set -euo pipefail

BIN_DIR=${1:-$HOME/.local/bin}
shift || true
TOOLS=("$@")
[ ${#TOOLS[@]} -gt 0 ] || TOOLS=(helm kubeconform kind kubectl)

HELM_VERSION=v4.3.3
KUBECONFORM_VERSION=v0.8.0
KIND_VERSION=v0.33.0
KUBECTL_VERSION=v1.37.0     # matches the kind node image (deploy/kind/cluster.yaml)

work=$(mktemp -d)
trap 'rm -rf "$work"' EXIT
cd "$work"
mkdir -p "$BIN_DIR"

for tool in "${TOOLS[@]}"; do
  case $tool in
    helm)
      f="helm-${HELM_VERSION}-linux-amd64.tar.gz"
      curl -sfLO "https://get.helm.sh/$f"
      curl -sfLO "https://get.helm.sh/$f.sha256sum"
      sha256sum -c "$f.sha256sum"
      tar -xzf "$f" linux-amd64/helm
      install -m 0755 linux-amd64/helm "$BIN_DIR/helm" ;;
    kubeconform)
      base="https://github.com/yannh/kubeconform/releases/download/${KUBECONFORM_VERSION}"
      curl -sfLO "$base/kubeconform-linux-amd64.tar.gz"
      curl -sfLO "$base/CHECKSUMS"
      grep " kubeconform-linux-amd64.tar.gz$" CHECKSUMS | sha256sum -c -
      tar -xzf kubeconform-linux-amd64.tar.gz kubeconform
      install -m 0755 kubeconform "$BIN_DIR/kubeconform" ;;
    kind)
      base="https://github.com/kubernetes-sigs/kind/releases/download/${KIND_VERSION}"
      curl -sfLO "$base/kind-linux-amd64"
      curl -sfLO "$base/kind-linux-amd64.sha256sum"
      sha256sum -c kind-linux-amd64.sha256sum
      install -m 0755 kind-linux-amd64 "$BIN_DIR/kind" ;;
    kubectl)
      base="https://dl.k8s.io/release/${KUBECTL_VERSION}/bin/linux/amd64"
      curl -sfLO "$base/kubectl"
      echo "$(curl -sfL "$base/kubectl.sha256")  kubectl" | sha256sum -c -
      install -m 0755 kubectl "$BIN_DIR/kubectl" ;;
    *) echo "unknown tool: $tool" >&2; exit 2 ;;
  esac
done
