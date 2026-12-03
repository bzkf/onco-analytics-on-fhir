#!/usr/bin/env bash
# Set up a local KinD cluster running llm-d-batch-gateway in front of Ollama, for testing
# `extract-genetics --batch-gateway-url`. See ../../README.md ("Running against
# llm-d-batch-gateway").
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"

CLUSTER_NAME="${CLUSTER_NAME:-aml-llm-extraction}"
NAMESPACE="${NAMESPACE:-batch-gateway}"
MODEL="${MODEL:-qwen2.5:0.5b}"
BATCH_GATEWAY_CHART="${BATCH_GATEWAY_CHART:-oci://ghcr.io/llm-d/charts/batch-gateway}"
BATCH_GATEWAY_VERSION="${BATCH_GATEWAY_VERSION:-1.0.1}"

for tool in kind kubectl helm; do
  command -v "${tool}" >/dev/null || { echo "missing required tool: ${tool}" >&2; exit 1; }
done

if kind get clusters | grep -qx "${CLUSTER_NAME}"; then
  echo "==> KinD cluster '${CLUSTER_NAME}' already exists"
else
  echo "==> creating KinD cluster '${CLUSTER_NAME}'"
  kind create cluster --name "${CLUSTER_NAME}" --config "${SCRIPT_DIR}/kind-config.yaml"
fi
kubectl config use-context "kind-${CLUSTER_NAME}" >/dev/null

kubectl create namespace "${NAMESPACE}" --dry-run=client -o yaml | kubectl apply -f -
kc() { kubectl --namespace "${NAMESPACE}" "$@"; }

echo "==> installing PostgreSQL, SeaweedFS (S3) and Ollama"
kc apply -f "${SCRIPT_DIR}/dependencies.yaml"
# The first pull of the Ollama image (several GB) can take a while.
kc wait --for=condition=Available --timeout=30m \
  deployment/postgres deployment/seaweedfs deployment/ollama

echo "==> pulling model '${MODEL}' into Ollama"
kc exec deployment/ollama -- ollama pull "${MODEL}"

echo "==> creating the batch gateway secret"
postgres_password="$(kc get secret postgres -o jsonpath='{.data.password}' | base64 -d)"
postgresql_url="postgresql://batch:${postgres_password}@postgres:5432/batch?sslmode=disable"
kc create secret generic batch-gateway-secrets \
  --from-literal=postgresql-url="${postgresql_url}" \
  --from-literal=s3-secret-access-key=s3secret \
  --dry-run=client -o yaml | kc apply -f -

echo "==> installing llm-d-batch-gateway ${BATCH_GATEWAY_VERSION}"
helm upgrade --install batch-gateway "${BATCH_GATEWAY_CHART}" \
  --version "${BATCH_GATEWAY_VERSION}" \
  --namespace "${NAMESPACE}" \
  --values "${SCRIPT_DIR}/batch-gateway-values.yaml" \
  --wait --timeout 10m

cat <<INFO

Done. Forward the batch gateway API server to localhost:

  kubectl --context kind-${CLUSTER_NAME} -n ${NAMESPACE} \\
    port-forward svc/batch-gateway-apiserver 8000:8000

then, from aml_llm_extraction/, run:

  uv run extract-genetics --input-dir data/letters --output-dir output \\
    --batch-gateway-url http://localhost:8000 --model ${MODEL} --num-ctx 16384 --num-predict 4096

Delete the cluster again with: kind delete cluster --name ${CLUSTER_NAME}
INFO
