#!/usr/bin/env bash
# Give Cargo a shallow clone of google-cloud-rust before a CI build. Cargo itself fetches the whole
# history: 400 MB, which takes minutes and fills the Actions cache. If a new Cargo version names
# the directory differently, it ignores this one and fetches as usual.
set -euo pipefail

db="${CARGO_HOME:-$HOME/.cargo}/git/db/google-cloud-rust-897e43a00a59c4d1"
rev="$(sed -n '/google-cloud-rust?rev=/{s/.*rev=\([0-9a-f]*\).*/\1/p;q;}' Cargo.lock)"
git init -q --bare "$db"
git -C "$db" cat-file -e "$rev" 2>/dev/null ||
  git -C "$db" fetch -q --depth=1 https://github.com/googleapis/google-cloud-rust "+$rev:refs/commit/$rev" ||
  rm -rf "$db"
