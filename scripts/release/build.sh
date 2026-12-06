#!/usr/bin/env bash
set -euo pipefail
bundle=${1:?output directory}
mkdir -p "$bundle"
stage=$(mktemp -d)
trap 'rm -rf "$stage"' EXIT
export IMAGE="ghcr.io/${GITHUB_REPOSITORY,,}"
source_url="https://github.com/$GITHUB_REPOSITORY"
docker buildx build --platform linux/amd64 --provenance=false \
  --label "org.opencontainers.image.source=$source_url" \
  --label "org.opencontainers.image.revision=$(git rev-parse HEAD)" \
  --label "org.opencontainers.image.version=$TAG" \
  --tag "$IMAGE:$TAG" --output "type=docker,dest=$bundle/image.tar" .
# crane push uses the same single-image archive representation as crane digest.
DIGEST=$(crane digest --tarball "$bundle/image.tar")
export DIGEST
[[ $DIGEST =~ ^sha256:[a-f0-9]{64}$ ]]

cp -R charts/kubecan "$stage/"
cp LICENSE "$stage/kubecan/LICENSE"
yq -i '.image.repository = strenv(IMAGE) | .image.tag = strenv(TAG) | .image.digest = strenv(DIGEST)' "$stage/kubecan/values.yaml"
SOURCE_URL="$source_url" yq -i '.annotations."org.opencontainers.image.source" = strenv(SOURCE_URL)' "$stage/kubecan/Chart.yaml"
helm package "$stage/kubecan" --version "${TAG#v}" --app-version "$TAG" -d "$bundle"
chart="$bundle/kubecan-${TAG#v}.tgz"
tar -xOzf "$chart" kubecan/LICENSE | cmp LICENSE -
helm lint --strict "$chart"
helm template kubecan "$chart" --namespace kubecan-system > "$stage/rendered.yaml"
for expr in \
  'select(.kind == "DaemonSet") | .spec.template.spec.containers[] | select(.name == "agent") | .image' \
  'select(.kind == "Deployment") | .spec.template.spec.containers[] | select(.name == "manager") | .image' \
  'select(.kind == "Deployment") | .spec.template.spec.containers[].env[] | select(.name == "PROBE_IMAGE") | .value'; do
  [[ $(yq -N "$expr" "$stage/rendered.yaml") == "$IMAGE@$DIGEST" ]] || { echo 'Rendered chart is not pinned to the tested image' >&2; exit 1; }
done
(cd "$bundle" && sha256sum image.tar "kubecan-${TAG#v}.tgz" > SHA256SUMS)
