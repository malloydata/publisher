#!/bin/sh
# Copyright (c) Credible Data Inc.
# SPDX-License-Identifier: MIT
#
# Scans a directory of Malloy packages for what Publisher 0.19.1 refuses or
# warns about at load. See README.md.
#
#   scripts/consistency-scan/run.sh <publisher-checkout> <packages-dir> [--json] [--depth N]
exec bun "$(dirname "$0")/run.ts" "$@"
