#!/usr/bin/env bash
set -euo pipefail
bundle=${1:?artifact directory}
cluster="release-${GITHUB_RUN_ID:-$$}-${GITHUB_RUN_ATTEMPT:-1}"
export KUBECONFIG
KUBECONFIG=$(mktemp)
trap 'kind delete cluster --name "$cluster"; rm -f "$KUBECONFIG"' EXIT
kind create cluster --name "$cluster" --wait 120s
kind load image-archive "$bundle/image.tar" --name "$cluster"
# Kind imports the offline archive by tag; the packaged defaults are separately
# rendered and checked by build.sh before any registry upload.
helm install kubecan "$bundle/kubecan-${TAG#v}.tgz" --kube-context "kind-$cluster" \
  --namespace kubecan-system --create-namespace --wait --set-string image.digest=''
bash test/e2e-kind.sh "kind-$cluster"
