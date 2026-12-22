#!/usr/bin/env bash
# Makes the workspace use dox_convert, dox_io and dox_annotation from a clone
# of the dox repo next to this one (../dox), not the versions on pub.dev. So
# the tests run on their newest code, also before a release of them.
#
# It clones the branch of dox with the same name as this one (a change in both
# repos), else v3.3. A ../dox that is there already is kept (local dev).
#
# It writes the root pubspec_overrides.yaml (gitignored, so it is never
# committed or published). Run `dart pub get` after it.
#
# On a tag (a release) it does nothing: the tests then use pub.dev only.
set -euo pipefail
if [ "${GITHUB_REF_TYPE:-}" = tag ]; then
  echo "tag $GITHUB_REF_NAME: dox_convert and dox_io come from pub.dev"
  exit 0
fi
root=$(cd "$(dirname "$0")/.." && pwd)
branch=${GITHUB_HEAD_REF:-${GITHUB_REF_NAME:-}}
url=https://github.com/dartondox/dox.git
if [ ! -d "$root/../dox" ]; then
  # refs/heads/ makes it an exact match. The main of dox is not the same line
  # of code as v3.3.
  if [ -z "$branch" ] || [ "$branch" = main ] ||
    ! git ls-remote --exit-code "$url" "refs/heads/$branch" >/dev/null; then
    branch=v3.3
  fi
  git clone --quiet --depth 1 --branch "$branch" "$url" "$root/../dox"
  echo "dox: branch $branch"
fi
# relative paths: they are right on Windows too
{
  echo '# written by ci/use-siblings.sh'
  echo 'dependency_overrides:'
  for name in dox_annotation dox_convert dox_io; do
    folder=../dox/packages/${name//_/-}
    if [ ! -f "$root/$folder/pubspec.yaml" ]; then
      echo "error: no $folder" >&2
      exit 1
    fi
    printf '  %s:\n    path: %s\n' "$name" "$folder"
  done
} > "$root/pubspec_overrides.yaml"
