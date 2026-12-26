#!/usr/bin/env bash
# Runs one job on the kind cluster with spark-submit (cluster mode: the driver runs in a pod).
# Usage: k8s/submit.sh <name> <main class> [more spark-submit options, e.g. --conf spark.ui.wait=30]
# Needs the SSH tunnel to the API server (localhost:33907). Image tag: IMAGE_TAG (default below).
set -euo pipefail

NAME="$1"
MAIN_CLASS="$2"
shift 2
IMAGE_TAG="${IMAGE_TAG:-0.3}"

export JAVA_HOME="$(/usr/libexec/java_home -v 21)"

# The driver pod has a fixed name (easy to find, port-forward, read logs), so remove the last run's pod.
kubectl delete pod -n spark "${NAME}-driver" --ignore-not-found

"$HOME/tools/spark-4.3.0-bin-hadoop3/bin/spark-submit" \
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
  "$@" \
  local:///opt/spark/app/billing-spark.jar
