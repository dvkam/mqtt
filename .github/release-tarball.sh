#!/usr/bin/env bash
# Downloads the tarball of the successful CI run for GITHUB_SHA into the new directory $1 and checks that it is VERSION.
set -euo pipefail
directory=$1
# A file of an earlier release in the directory could pass for the one of this run.
mkdir "$directory"
if ! grep -Fxq -- "## $VERSION" CHANGELOG.md; then
  echo "CHANGELOG.md has no section \"## $VERSION\"" >&2
  exit 1
fi
run=$(gh run list --repo "$GITHUB_REPOSITORY" --workflow ci.yml --branch main --event push --commit "$GITHUB_SHA" \
  --status success --limit 1 --json databaseId --jq '.[0].databaseId // empty')
if [[ -z $run ]]; then
  echo "CI has no successful run on main for $GITHUB_SHA" >&2
  exit 1
fi
gh run download "$run" --repo "$GITHUB_REPOSITORY" --name mqtt-tarball --dir "$directory"
if [[ $(ls "$directory") != "durable-mqtt-$VERSION.tgz" ]]; then
  echo "CI run $run packed something else: $(ls "$directory")" >&2
  exit 1
fi
packed=$(tar -xOf "$directory/durable-mqtt-$VERSION.tgz" package/package.json | node -p 'const p = JSON.parse(require("node:fs").readFileSync(0, "utf8")); p.name + "@" + p.version')
if [[ $packed != "durable-mqtt@$VERSION" ]]; then
  echo "The tarball contains $packed" >&2
  exit 1
fi
echo "$packed from CI run $run, commit $GITHUB_SHA"
sha256sum "$directory/durable-mqtt-$VERSION.tgz"
