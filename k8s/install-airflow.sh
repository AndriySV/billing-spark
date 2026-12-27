#!/usr/bin/env bash
# Installs or upgrades Airflow in the namespace "airflow" of the kind cluster. Safe to run again.
# Needs the SSH tunnel to the API server, and Helm >= 3.19 in ~/tools (chart 1.22.0 requires it).
set -euo pipefail

HELM="$HOME/tools/helm-v3.22.2/darwin-arm64/helm"
K8S_DIR="$(cd "$(dirname "$0")" && pwd)"

kubectl create namespace airflow --dry-run=client -o yaml | kubectl apply -f -

# Create a secret only if it is missing: a new fernet key could not decrypt the stored passwords.
create_secret() {
  kubectl get secret -n airflow "$1" >/dev/null 2>&1 ||
    kubectl create secret generic "$1" -n airflow --from-literal="$2=$3"
}
create_secret airflow-api-secret api-secret-key "$(openssl rand -hex 16)"
create_secret airflow-jwt jwt-secret "$(openssl rand -hex 32)"
create_secret airflow-fernet fernet-key "$(openssl rand -base64 32 | tr '+/' '-_')"

"$HELM" repo add apache-airflow https://airflow.apache.org --force-update
# No --wait: the database migration job runs after the install, and the pods wait for it.
"$HELM" upgrade --install airflow apache-airflow/airflow --version 1.22.0 \
  --namespace airflow -f "${K8S_DIR}/airflow-values.yaml" --timeout 15m

for workload in $(kubectl get deploy,statefulset -n airflow -o name); do
  kubectl rollout status -n airflow "${workload}" --timeout=600s
done
kubectl get pods -n airflow
