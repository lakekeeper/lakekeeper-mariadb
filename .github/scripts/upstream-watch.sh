#!/usr/bin/env bash
# Opens an issue when Lakekeeper has a release newer than the tag in Cargo.toml.
# The issue lists the upstream changes this repository has to follow.
# Needs `gh` with GH_TOKEN, and permission to create issues.
set -euo pipefail

UPSTREAM=lakekeeper/lakekeeper
BIN=crates/lakekeeper-bin
MIGRATIONS=crates/lakekeeper-storage-postgres/migrations
STORE_PATHS=(
    crates/lakekeeper/src/service/catalog_store.rs
    crates/lakekeeper/src/service/catalog_store
    crates/lakekeeper-storage-postgres/src
)
# GitHub rejects issue bodies above 65536 characters.
MAX_DIFF_CHARS=30000

pinned=$(sed -nE 's/^lakekeeper = \{ git = "[^"]+", tag = "([^"]+)".*/\1/p' Cargo.toml)
if [[ -z $pinned ]]; then
    echo "Found no tag on the lakekeeper dependency in Cargo.toml." >&2
    exit 1
fi
latest=$(gh release view --repo "$UPSTREAM" --json tagName --jq .tagName)

newest=$(printf '%s\n%s\n' "$pinned" "$latest" | sort -V | tail -n1)
if [[ $latest == "$pinned" || $newest != "$latest" ]]; then
    echo "Pinned to $pinned, latest Lakekeeper release is $latest. Nothing to do."
    exit 0
fi

title="Update to Lakekeeper $latest"
existing=$(gh issue list --state all --search "\"$title\" in:title" --json title \
    --jq "map(select(.title == \"$title\")) | length")
if [[ $existing != 0 ]]; then
    echo "Issue \"$title\" exists."
    exit 0
fi

work=$(mktemp -d)
git clone --quiet --bare --filter=blob:none "https://github.com/$UPSTREAM.git" "$work/upstream.git"
up() { git -C "$work/upstream.git" "$@"; }
# A tag on a deleted release branch is not part of the clone.
up fetch --quiet origin tag "$pinned" tag "$latest"

migrations=$(up diff --name-only --diff-filter=A "$pinned" "$latest" -- "$MIGRATIONS")
bin_diff=$(up diff "$pinned" "$latest" -- "$BIN")
store_commits=$(up log --no-merges --format='- %s' "$pinned..$latest" -- "${STORE_PATHS[@]}")

if (( ${#bin_diff} > MAX_DIFF_CHARS )); then
    bin_diff="${bin_diff:0:MAX_DIFF_CHARS}
... (cut, see the compare link)"
fi

body=$(cat <<EOF
Lakekeeper [$latest](https://github.com/$UPSTREAM/releases/tag/$latest) is out. This repository builds on $pinned.

To update, set the tag of all Lakekeeper crates in \`Cargo.toml\` to \`$latest\`, then follow the changes below. Full diff: https://github.com/$UPSTREAM/compare/$pinned...$latest

### New Postgres migrations

These change the catalog schema. The MariaDB backend needs matching migrations.

${migrations:-None.}

### Changes to the server binary

\`$BIN\` here is a copy of the upstream crate. Apply these changes to it.

<details><summary>Diff of $BIN</summary>

\`\`\`\`diff
${bin_diff:-No changes.}
\`\`\`\`

</details>

### Commits that changed the store traits or the Postgres backend

Changed trait methods fail the build. Changed behavior in the Postgres backend needs the same change in the MariaDB backend.

${store_commits:-None.}
EOF
)

gh issue create --title "$title" --body "$body"
