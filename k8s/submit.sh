#!/usr/bin/env bash
# Runs one job on the kind cluster with spark-submit (cluster mode: the driver runs in a pod).
# Usage: k8s/submit.sh <name> <main class> [spark-submit options] [-- job args]
#   e.g. k8s/submit.sh clean-invoices dev.learning.billingspark.jobs.CleanInvoicesJob \
#          --conf spark.ui.wait=30 -- /data/raw /data/clean /data/rejected 2026-12-26
# Needs the SSH tunnel to the API server (localhost:33907). Image tag: IMAGE_TAG (default below).
set -euo pipefail

NAME="$1"
MAIN_CLASS="$2"
shift 2
IMAGE_TAG="${IMAGE_TAG:-0.7}"

# Split the rest at "--": before it are spark-submit options, after it are the job's main() args.
SPARK_OPTS=()
while [[ $# -gt 0 && "$1" != "--" ]]; do
  SPARK_OPTS+=("$1")
  shift
done
[[ $# -gt 0 ]] && shift
JOB_ARGS=("$@")

export JAVA_HOME="$(/usr/libexec/java_home -v 21)"
# A SPARK_HOME from the caller's shell wins over the script's own folder, so set it here.
# It must be the same Spark version as the job image.
export SPARK_HOME="$HOME/tools/spark-4.2.1-bin-hadoop3"
K8S_DIR="$(cd "$(dirname "$0")" && pwd)"

# The driver pod has a fixed name (easy to find, port-forward, read logs), so remove the last run's pod.
kubectl delete pod -n spark "${NAME}-driver" --ignore-not-found

# The PVC billing-data (k8s/billing-data-pvc.yaml) is mounted at /data in the driver AND the executors:
# executors read and write the files themselves, the driver does not pass data to them.
# The driver also writes its event log there, for the History Server (k8s/history-server.yaml).
# The pod template lets pods reach Kafka and Postgres on the server (ast-lab -> 172.24.0.1).
"$SPARK_HOME/bin/spark-submit" \
  --master k8s://https://localhost:33907 \
  --deploy-mode cluster \
  --name "${NAME}" \
  --class "${MAIN_CLASS}" \
  --conf spark.kubernetes.namespace=spark \
  --conf spark.kubernetes.authenticate.driver.serviceAccountName=spark-driver \
  --conf spark.kubernetes.container.image="billing-spark:${IMAGE_TAG}" \
  --conf spark.kubernetes.container.image.pullPolicy=IfNotPresent \
  --conf spark.kubernetes.driver.pod.name="${NAME}-driver" \
  --conf spark.executor.instances=2 \
  --conf spark.kubernetes.driver.volumes.persistentVolumeClaim.data.options.claimName=billing-data \
  --conf spark.kubernetes.driver.volumes.persistentVolumeClaim.data.mount.path=/data \
  --conf spark.kubernetes.executor.volumes.persistentVolumeClaim.data.options.claimName=billing-data \
  --conf spark.kubernetes.executor.volumes.persistentVolumeClaim.data.mount.path=/data \
  --conf spark.kubernetes.driver.podTemplateFile="${K8S_DIR}/pod-template.yaml" \
  --conf spark.kubernetes.executor.podTemplateFile="${K8S_DIR}/pod-template.yaml" \
  --conf spark.eventLog.enabled=true \
  --conf spark.eventLog.dir=file:/data/spark-events \
  ${SPARK_OPTS[@]+"${SPARK_OPTS[@]}"} \
  local:///opt/spark/app/billing-spark.jar \
  ${JOB_ARGS[@]+"${JOB_ARGS[@]}"}
