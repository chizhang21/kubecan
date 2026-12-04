#!/usr/bin/env bash
set -euo pipefail
bundle=${1:?tested bundle directory}
image="ghcr.io/${GITHUB_REPOSITORY,,}"
version=${TAG#v}
chart="oci://${image%/*}/charts/kubecan"
digest=$(crane digest --tarball "$bundle/image.tar")
tmp=$(mktemp -d)
trap 'rm -rf "$tmp"' EXIT
export DOCKER_CONFIG="$tmp/docker" HELM_REGISTRY_CONFIG="$tmp/helm.json"
printf '%s' "$GH_TOKEN" | crane auth login ghcr.io -u "$GITHUB_ACTOR" --password-stdin
printf '%s' "$GH_TOKEN" | helm registry login ghcr.io -u "$GITHUB_ACTOR" --password-stdin
bash scripts/release/oci.sh "$bundle" "$image"

cat >"$tmp/notes" <<EOF
Image (linux/amd64): \`$image:$TAG\`
Tested digest: \`$image@$digest\`

Install the Helm chart (Kubernetes 1.30+):

\`\`\`sh
helm upgrade --install kubecan $chart --version $version --namespace kubecan-system --create-namespace --wait
\`\`\`
EOF
prerelease=false
args=()
if [[ $TAG == *-rc.* ]]; then prerelease=true; args+=(--prerelease --latest=false); fi
if gh api "repos/$GITHUB_REPOSITORY/releases/tags/$TAG" >"$tmp/release" 2>"$tmp/error"; then
  jq -e --arg tag "$TAG" --arg digest "$digest" --argjson pre "$prerelease" \
    '.tag_name == $tag and (.draft | not) and .prerelease == $pre and (.body | contains($digest))' "$tmp/release" >/dev/null || {
      echo "Existing GitHub Release differs; refusing to modify it" >&2; exit 1;
    }
elif grep -Fq '(HTTP 404)' "$tmp/error"; then
  gh release create "$TAG" --repo "$GITHUB_REPOSITORY" --verify-tag --title "$TAG" --notes-file "$tmp/notes" "${args[@]}"
else
  cat "$tmp/error" >&2; exit 1
fi
