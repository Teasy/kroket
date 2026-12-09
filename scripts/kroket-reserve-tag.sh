#!/usr/bin/env bash
set -euo pipefail
tag="${1:?tag required}"
test "$(git rev-parse HEAD)" = "$GITHUB_SHA"
existing="$(git ls-remote origin "refs/tags/$tag" "refs/tags/$tag^{}")"
if [ -z "$existing" ]; then
  # Reserve the tag before the long compilation, while this commit
  # is still the development branch tip. Never move an existing tag.
  head="$(git ls-remote --refs origin refs/heads/kroket-dev | cut -f1)"
  test "$head" = "$GITHUB_SHA" || {
    echo "::error::Branch advanced before tag reservation; create the exact release tag using an authorized Git client."
    exit 1
  }
  git tag "$tag" "$GITHUB_SHA"
  git push origin "refs/tags/$tag:refs/tags/$tag"
fi
refs="$(git ls-remote origin "refs/tags/$tag" "refs/tags/$tag^{}")"
actual="$(printf '%s\n' "$refs" | awk -v ref="refs/tags/$tag" '$2 == ref {sha=$1} $2 == ref "^{}" {peeled=$1} END {print peeled ? peeled : sha}')"
test "$actual" = "$GITHUB_SHA" || {
  echo "::error::Release tag does not point to the build commit; refusing to move it."
  exit 1
}
