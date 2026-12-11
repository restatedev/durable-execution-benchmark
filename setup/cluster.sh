#!/usr/bin/env bash
# Cluster setup that isn't an EKS managed add-on. Run once after `terraform apply` (idempotent).
#   - kubeconfig context `bench`
#   - storage classes: local-nvme (local-path provisioner on the server nodes' NVMe), gp3 (default),
#     gp3-data (the ebs profile's data volumes: 20,000 IOPS, 600 MiB/s)
#   - harness namespace and identities (bench)
#   - monitoring: kube-prometheus-stack
#   - buildkit namespace for in-cluster arm64 image builds (build-image.sh)
# Environment: BENCH_TAGS, e.g. 'bench=durable-exec,created-by=me' (tags of the gp3 volumes).
set -euo pipefail
HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
TF="$HERE/terraform"
PROM_STACK_VERSION=92.14.0

CLUSTER="$(terraform -chdir="$TF" output -raw cluster_name)"
REGION="$(terraform -chdir="$TF" output -raw region)"
aws eks update-kubeconfig --name "$CLUSTER" --region "$REGION" --alias bench >/dev/null
kubectl config use-context bench >/dev/null

kubectl apply -f "$HERE/k8s/local-path-provisioner.yaml"

tags="${BENCH_TAGS:-bench=durable-exec},bench-system=shared"
EBS_TAG_PARAMETERS="$(echo "$tags" | tr ',' '\n' | awk -F= 'NF==2 {printf "  tagSpecification_%d: \"%s=%s\"\n", ++n, $1, $2}')"
export EBS_TAG_PARAMETERS
envsubst '${EBS_TAG_PARAMETERS}' <"$HERE/k8s/storageclass-gp3.yaml" | kubectl apply -f -
# The data class also tags each volume with its claim's namespace (the EBS CSI driver's tag templates).
n="$(echo "$tags" | tr ',' '\n' | awk -F= 'NF==2' | wc -l)"
EBS_TAG_PARAMETERS="$EBS_TAG_PARAMETERS
  tagSpecification_$((n + 1)): \"bench-namespace={{ .PVCNamespace }}\"" \
  envsubst '${EBS_TAG_PARAMETERS}' <"$HERE/k8s/storageclass-gp3-data.yaml" | kubectl apply -f -
# EKS may ship a gp2 class marked as default; gp3 is the only default.
if kubectl get storageclass gp2 >/dev/null 2>&1; then
  kubectl annotate storageclass gp2 storageclass.kubernetes.io/is-default-class=false --overwrite
fi

kubectl apply -f "$HERE/k8s/harness.yaml"
kubectl create namespace buildkit --dry-run=client -o yaml | kubectl apply -f -

helm upgrade --install monitoring oci://ghcr.io/prometheus-community/charts/kube-prometheus-stack \
  --version "$PROM_STACK_VERSION" --namespace monitoring --create-namespace \
  -f "$HERE/k8s/monitoring-values.yaml" --wait --timeout 15m

kubectl get nodes -L bench/pool,topology.kubernetes.io/zone,node.kubernetes.io/instance-type
