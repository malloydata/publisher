#!/usr/bin/env bash
# Copyright (c) Credible Data Inc.
# SPDX-License-Identifier: MIT
#
# Download the recorded optimization app into recorded-run/feederwatch-optimization/, the
# package step 6 of the intro to Publisher loads. It is about 12 MB unpacked, so it is not
# committed: it is a tarball pinned to one revision of a public gist, checked against its
# SHA-256 before it is unpacked.
#
# Usage: scripts/fetch-recording.sh
#   Does nothing if the app is already there. Delete recorded-run/feederwatch-optimization/
#   to fetch it again.
#
# To publish a new recording: rebuild the app (recorded-run/README.md), tar it as
# feederwatch-recording-<n>.tar.gz from recorded-run/, push it to a gist, and change NAME, URL
# and SHA256 below to that file, the gist revision's raw URL and its checksum.
set -euo pipefail

NAME="feederwatch-recording-5.tar.gz"
URL="https://gist.githubusercontent.com/jswir/075b2fd3604a4573fa1cf8307c805a87/raw/80aed7a07cb1676c55683b0cd43da56fc622a40a/$NAME"
SHA256="04af226404d7862b70269d74155adde4916d4e8ef2cbac198994f2cc99ff2da4"

HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
DEST="$HERE/recorded-run"
APP="$DEST/feederwatch-optimization"

if [ -f "$APP/publisher.json" ]; then
  echo "The recorded app is already at $APP."
  exit 0
fi

TMP="$(mktemp -d)"
trap 'rm -rf "$TMP"' EXIT

echo "Downloading the recorded app ($NAME, about 1.6 MB)..."
curl -fsSL --retry 3 -o "$TMP/$NAME" "$URL"

if command -v sha256sum >/dev/null 2>&1; then
  GOT="$(sha256sum "$TMP/$NAME" | cut -d' ' -f1)"
else
  GOT="$(shasum -a 256 "$TMP/$NAME" | cut -d' ' -f1)"
fi
if [ "$GOT" != "$SHA256" ]; then
  echo "The download's SHA-256 is $GOT, expected $SHA256. Nothing was unpacked." >&2
  exit 1
fi

mkdir -p "$TMP/unpacked"
tar -xzf "$TMP/$NAME" -C "$TMP/unpacked"
if [ ! -f "$TMP/unpacked/feederwatch-optimization/publisher.json" ]; then
  echo "The tarball has no feederwatch-optimization/publisher.json. Nothing was unpacked." >&2
  exit 1
fi
rm -rf "$APP"
mv "$TMP/unpacked/feederwatch-optimization" "$APP"
echo "The recorded app is at $APP."
