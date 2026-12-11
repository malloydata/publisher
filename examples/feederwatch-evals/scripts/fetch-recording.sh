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

NAME="feederwatch-recording-7.tar.gz"
URL="https://gist.githubusercontent.com/jswir/075b2fd3604a4573fa1cf8307c805a87/raw/8b4406e88b5c8952d172a6c41686d8b8b24bf759/$NAME"
SHA256="9a85facb1bed604e8e58a6420cdf94314e0e5540fe4171417c6ab4b5a009da32"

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
