#!/usr/bin/env bash
# Publish the tested bundle without replacing an existing version. Registry
# credentials must already be configured for crane and Helm.
set -euo pipefail
bundle=${1:?bundle directory}
image=${2:?OCI image repository}
charts="${image%/*}/charts"
version=${TAG#v}
chart="$bundle/kubecan-$version.tgz"
ref="$charts/kubecan:$version"
(cd "$bundle" && sha256sum --check SHA256SUMS)
expected=$(crane digest --tarball "$bundle/image.tar")
chart_hash="sha256:$(sha256sum "$chart" | cut -d' ' -f1)"

# Only a registry's explicit "not found" is a green light to push.
# A transport, auth, or rate-limit failure must not turn into an overwrite.
manifest() {
  local error_file=$1
  if crane manifest "$2" 2>"$error_file"; then return 0; fi
  if grep -Eq ': (MANIFEST_UNKNOWN|NAME_UNKNOWN):' "$error_file"; then return 0; fi
  cat "$error_file" >&2
  return 1
}
check_chart() {
  jq -e --arg hash "$chart_hash" '
    .config.mediaType == "application/vnd.cncf.helm.config.v1+json" and
    (.layers | length) == 1 and
    .layers[0].mediaType == "application/vnd.cncf.helm.chart.content.v1.tar+gzip" and
    .layers[0].digest == $hash' >/dev/null
}

err=$(mktemp)
trap 'rm -f "$err"' EXIT
im=$(manifest "$err" "$image:$TAG")
cm=$(manifest "$err" "$ref")
if [[ -n $im && $(crane digest "$image:$TAG") != "$expected" ]]; then
  echo "Refusing to overwrite $image:$TAG" >&2; exit 1
fi
if [[ -n $cm ]] && ! check_chart <<<"$cm"; then
  echo "Refusing to overwrite $ref" >&2; exit 1
fi
if [[ -z $im ]]; then crane push "$bundle/image.tar" "$image:$TAG"; fi
[[ $(crane digest "$image:$TAG") == "$expected" ]] || { echo 'Published image digest mismatch' >&2; exit 1; }
if [[ -z $cm ]]; then helm push "$chart" "oci://$charts"; fi
crane manifest "$ref" | check_chart
