#!/usr/bin/env bash
# Builds the job image on the Linux server (Docker context "ast-lab") and loads it
# into the kind cluster there. kind has no registry, so "kind load" copies the image
# into the node; pods must use imagePullPolicy: IfNotPresent.
# Usage: k8s/build-image.sh [tag]   (default tag: 0.1)
set -euo pipefail

TAG="${1:-0.1}"
IMAGE="billing-spark:${TAG}"
CONTEXT="ast-lab"
SERVER="ast-lab"
CLUSTER="kind"
ROOT="$(cd "$(dirname "$0")/.." && pwd)"
STAGE="${ROOT}/target/docker"

# Spark is "provided": the base image already has it.
export JAVA_HOME="$(/usr/libexec/java_home -v 21)"
# Optional Maven settings: MVN_SETTINGS, or a settings.xml next to the repository folder.
SETTINGS="${MVN_SETTINGS:-${ROOT}/../settings.xml}"
MVN_OPTS_SETTINGS=()
[[ -f "${SETTINGS}" ]] && MVN_OPTS_SETTINGS=(-s "${SETTINGS}")

mvn ${MVN_OPTS_SETTINGS[@]+"${MVN_OPTS_SETTINGS[@]}"} -f "${ROOT}/pom.xml" -o -q clean package \
  -DskipTests -Dspark.scope=provided

# Small build context: only the Dockerfile and the jar are sent to the server, not data/.
rm -rf "${STAGE}" && mkdir -p "${STAGE}"
cp "${ROOT}/k8s/Dockerfile" "${STAGE}/"
cp "${ROOT}"/target/billing-spark-*-fat.jar "${STAGE}/billing-spark.jar"

docker --context "${CONTEXT}" build -t "${IMAGE}" "${STAGE}"
ssh "${SERVER}" kind load docker-image "${IMAGE}" --name "${CLUSTER}"
