#!/usr/bin/env bash
# Copyright (c) Credible Data Inc.
# SPDX-License-Identifier: MIT

# Point tags at an image that is already pushed and signed.
#
#   scripts/release/tag-image.sh <image> <digest> <tag>...
#
# The tags are added to the manifest list <image>@<digest> as it is, and each
# is read back: a tag that resolves to any other digest fails the run, so a tag
# only ever names the bytes that were signed and verified.

set -euo pipefail

IMAGE="$1"
DIGEST="$2"
shift 2
[ "$#" -gt 0 ] || exit 0

args=()
for tag in "$@"; do
  args+=(-t "${IMAGE}:${tag}")
done
docker buildx imagetools create "${args[@]}" "${IMAGE}@${DIGEST}"

for tag in "$@"; do
  got=$(docker buildx imagetools inspect "${IMAGE}:${tag}" --format '{{json .Manifest}}' | jq -r .digest)
  if [ "$got" != "$DIGEST" ]; then
    echo "::error title=Tag names other bytes::${IMAGE}:${tag} resolves to ${got}, not the signed ${DIGEST}"
    exit 1
  fi
  echo "${IMAGE}:${tag} -> ${DIGEST}"
done
