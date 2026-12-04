#!/usr/bin/env bash
# Validate tag policy without creating refs in the real repository.
set -euo pipefail
check=$(cd "$(dirname "$0")/.." && pwd)/scripts/release/validate.sh
repo=$(mktemp -d)
trap 'rm -rf "$repo"' EXIT
git init -q -b main "$repo"
cd "$repo"
commit() { git -c user.name=Test -c user.email=test@localhost commit -q --allow-empty -m "$1"; }
reject() { if TAG=$1 bash "$check" >/dev/null 2>&1; then echo "Unexpectedly accepted $1" >&2; exit 1; fi; }
commit first
git tag v1.2.3
git -c user.name=Test -c user.email=test@localhost tag -a v1.2.4-rc.1 -m rc
commit second
git update-ref refs/remotes/origin/main HEAD
git checkout -q --detach HEAD~1
for tag in v1.2.3 v1.2.4-rc.1; do TAG=$tag bash "$check"; done
for tag in v01.2.3 v1.2 v1.2.3-rc.01 v1.2.3+meta v1.2.3-beta; do git tag "$tag"; reject "$tag"; done
commit off-main
git tag v1.2.4
reject v1.2.4      # outside main
reject v1.2.3      # checkout does not match the tagged commit
