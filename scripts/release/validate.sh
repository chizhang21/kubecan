#!/usr/bin/env bash
set -euo pipefail

number='(0|[1-9][0-9]*)'
if [[ ! ${TAG:?} =~ ^v${number}\.${number}\.${number}(-rc\.${number})?$ || ${#TAG} -gt 128 ]]; then
  echo 'Expected an image-safe vX.Y.Z or vX.Y.Z-rc.N tag' >&2
  exit 1
fi
commit=$(git rev-parse HEAD)
[[ $(git rev-parse "refs/tags/$TAG^{commit}") == "$commit" ]] || { echo 'Tag no longer points to the tested commit' >&2; exit 1; }
git merge-base --is-ancestor "$commit" refs/remotes/origin/main || { echo 'Release commit is not on main' >&2; exit 1; }
