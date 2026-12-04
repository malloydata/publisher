#!/usr/bin/env bash
# Copyright (c) Credible Data Inc.
# SPDX-License-Identifier: MIT

# Verify an image's keyless signature against the workflow that signs it.
#
#   scripts/release/verify-image.sh <image>@<digest>
#
# The identity is docker-image.yml, the reusable workflow that signs (Fulcio
# puts its job_workflow_ref in the certificate), run from main, the only branch
# whose runs can push the image; the identity found is printed. The caller
# names the exact digest it means: a signature proves who built it, not which
# release it belongs to. Docker Hub does not always serve a just-pushed signature at once
# (two releases failed with "no signatures found" seconds after the push and
# passed on a re-run), so that one error is retried with backoff, 6 attempts
# over about 2.5 minutes. Any other error, an identity or issuer mismatch
# included, fails at once.

set -euo pipefail

IMAGE="$1"
errfile=$(mktemp)
attempts=6
delay=5
for attempt in $(seq 1 "$attempts"); do
  if verified=$(cosign verify "$IMAGE" \
    --certificate-identity "https://github.com/${GITHUB_REPOSITORY}/.github/workflows/docker-image.yml@refs/heads/main" \
    --certificate-oidc-issuer https://token.actions.githubusercontent.com \
    2>"$errfile"); then
    status=0
  else
    status=$?
  fi
  cat "$errfile" >&2
  if [ "$status" -eq 0 ]; then
    break
  fi
  if ! grep -q 'no signatures found' "$errfile" || [ "$attempt" -eq "$attempts" ]; then
    exit "$status"
  fi
  echo "::warning title=Signature not visible yet::attempt ${attempt}/${attempts} found no signature for ${IMAGE}; retrying in ${delay}s"
  sleep "$delay"
  delay=$((delay * 2))
done
identity=$(jq -r '.[0].optional.Subject' <<<"$verified")
echo "::notice title=Image signed::${IMAGE} signed by ${identity}"
