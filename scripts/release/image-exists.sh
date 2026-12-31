#!/usr/bin/env bash
# Copyright (c) Credible Data Inc.
# SPDX-License-Identifier: MIT

# Whether an image tag exists on its registry.
#
#   scripts/release/image-exists.sh <image>:<tag>
#
# Exits 0 when it exists and 1 when the registry says it does not. Any other
# failure (a rate limit, an outage, a login problem) exits 2 with the error, so
# a caller never reads "could not ask" as "not there".

set -uo pipefail

errfile=$(mktemp)
if docker manifest inspect "$1" >/dev/null 2>"$errfile"; then
  exit 0
fi
if grep -qiE 'no such manifest|manifest unknown|not found' "$errfile"; then
  exit 1
fi
cat "$errfile" >&2
exit 2
