# syntax=docker/dockerfile:1.4
# Copyright (c) Credible Data Inc.
# SPDX-License-Identifier: MIT

# Java for generate-api-types scripts
FROM amazoncorretto:21.0.8 AS java-base

FROM oven/bun:1.4.4-slim AS base-deps

# `apt-get upgrade` because the Debian packages in oven/bun's layer are frozen at
# the date that tag was published. Without it every image built from the same tag
# ships the same package versions, including ones Debian has since patched.
#
# No dnsutils: nothing in the server calls dig or nslookup, and its bind9-libs
# dependency brings liblmdb0 and libxml2, which carry CRITICAL CVEs Debian has
# not fixed.
#
# APT_REFRESH exists to invalidate this layer. BuildKit caches a RUN by its
# parent layer and its command text, so while the base tag keeps its digest the
# upgrade would run once and its package versions would freeze in the build
# cache. CI passes the UTC date (for example 2026-10-01), so the layer, and every
# layer after it, rebuilds at least daily. A local build that passes nothing
# caches as before.
ARG APT_REFRESH=
RUN echo "apt refresh: ${APT_REFRESH:-not set}" && \
    apt-get update && apt-get upgrade -y && apt-get install -y --no-install-recommends \
    curl ca-certificates unzip git \
    openssl libcurl4 libssl3 iputils-ping file && \
    update-ca-certificates && \
    rm -rf /var/lib/apt/lists/*

# DuckDB CLI version, pinned to @duckdb/node-api (the query engine) so the
# CLI bakes extensions into the same ~/.duckdb/extensions/v<version>/ dir
# the runtime reads. CI passes --build-arg DUCKDB_VERSION derived from the
# lockfile (the source of truth); the default below is a fallback for plain
# `docker build`, kept in sync by scripts/sync-duckdb-version.js and enforced
# by the CI consistency check.
#
# The CLI and its extensions go under the home of `bun` (uid 1000, shipped by
# the oven/bun base), the user the server runs as, because DuckDB resolves
# ~/.duckdb from HOME. Installed as root with HOME pointed there, then handed to
# that user in the same layer, so the chown adds no copy of the files.
ARG DUCKDB_VERSION=1.5.5
RUN DUCKDB_VERSION=${DUCKDB_VERSION} HOME=/home/bun bash -c "curl -L https://install.duckdb.org | bash" && \
    ln -s /home/bun/.duckdb/cli/${DUCKDB_VERSION}/duckdb /usr/local/bin/duckdb && \
    HOME=/home/bun duckdb -c "INSTALL snowflake FROM community; LOAD snowflake; SELECT snowflake_version();" || \
    echo "Snowflake verification skipped (offline build)" && \
    chown -R bun:bun /home/bun/.duckdb

# No Node runtime. The server runs under Bun (CMD below) and nothing in it spawns
# `node`; where a `node` command is needed, the oven/bun base provides one that
# resolves to Bun. The NodeSource apt package is deliberately not installed: it
# hard-depends on python3, which brings the Debian python3.13 packages and their
# unfixed CVEs into the runtime image for a runtime nothing here uses.

# ADBC Snowflake driver + shim (ADBC-SHIM). Kept in its own stage so the
# compiler never reaches the runtime image and so a broken driver/shim pair
# fails the BUILD. Removal: see packages/server/adbc-shim/README.md.
#
# Downloaded directly rather than through the upstream installer's `curl … | sh`,
# and checked against the digest GitHub publishes: this is a 16MB native library
# dlopen'd into the server process, and a version tag is mutable — an asset can
# be re-uploaded under it. Pin the bytes, not the name.
#
# No `|| echo` fallback, unlike the extension install in base-deps: a failed
# fetch FAILS THE BUILD. That tolerance is exactly what let this ship broken
# once. An image without the driver cannot answer a single Snowflake query and
# must not leave the builder reporting success.
#
# The shim (packages/server/adbc-shim/) is compiled here and installed under the
# driver's own file name, with the real driver renamed beside it; selftest.c
# dlopens the pair the way the driver manager will and fails the build if the
# chain does not come up. No network, no credentials.
#
# When bumping DUCKDB_VERSION, re-check this: the community extension moves with
# DuckDB and the driver ABI may move with it, and a mismatch surfaces only at
# query time.
# Same base as `final` ON PURPOSE: `-ldl` binds the shim's dlopen to this
# glibc (dlopen@GLIBC_2.34), and the selftest below runs against THIS libc. A
# final stage on a different base would pass the selftest here and fail to load
# the shim at runtime, where only smoke-test 4b would notice. Change both or
# neither -- including the `apt-get upgrade`, which is why this stage reads
# APT_REFRESH too.
FROM oven/bun:1.4.4-slim AS adbc-driver
ARG ADBC_SNOWFLAKE_VERSION=1.12.0
ARG ADBC_SNOWFLAKE_SHA256_AMD64=9f3b44bd2c5d1a84acd1dadf7b9995e47bad78ca37f799c9e8460ac196fd319c
ARG ADBC_SNOWFLAKE_SHA256_ARM64=7648311005788d9576ee06ced1efd0f4f5849a5e70ef9946abad08588e312283
ARG APT_REFRESH=
RUN echo "apt refresh: ${APT_REFRESH:-not set}" && \
    apt-get update && apt-get upgrade -y && apt-get install -y --no-install-recommends curl ca-certificates gcc libc6-dev && \
    update-ca-certificates && \
    rm -rf /var/lib/apt/lists/*
RUN mkdir -p /out && ADBC_ARCH="$(dpkg --print-architecture)" && \
    if [ "${ADBC_ARCH}" = "amd64" ]; then ADBC_SHA="${ADBC_SNOWFLAKE_SHA256_AMD64}"; \
    else ADBC_SHA="${ADBC_SNOWFLAKE_SHA256_ARM64}"; fi && \
    curl -fsSL --retry 8 --retry-delay 3 --retry-max-time 180 --retry-all-errors \
      -o /tmp/adbc-snowflake.tar.gz \
      "https://github.com/adbc-drivers/snowflake/releases/download/go/v${ADBC_SNOWFLAKE_VERSION}/snowflake_linux_${ADBC_ARCH}_v${ADBC_SNOWFLAKE_VERSION}.tar.gz" && \
    echo "${ADBC_SHA}  /tmp/adbc-snowflake.tar.gz" | sha256sum -c - && \
    tar -xzf /tmp/adbc-snowflake.tar.gz -C /tmp libadbc_driver_snowflake.so && \
    mv /tmp/libadbc_driver_snowflake.so /out/libadbc_driver_snowflake.real.so && \
    rm -f /tmp/adbc-snowflake.tar.gz
# ADBC-SHIM: compile + self-test. Without the shim this stage ends at the mv
# above, with the driver kept under its real name.
#
# adbc.h is the ABI the shim wraps, vendored byte-for-byte from
# apache/arrow-adbc@7f35429e (c/include/arrow-adbc/adbc.h). The digest makes a
# re-vendor deliberate: update it and the provenance line in the shim's README
# together, and re-read the AdbcDriver struct layout when you do.
ARG ADBC_HEADER_SHA256=b6ce3eb8394d4877af1693654d34bc11648a2dfb1f0eacc0c47d062ca69feb71
COPY packages/server/adbc-shim/ /src/adbc-shim/
RUN echo "${ADBC_HEADER_SHA256}  /src/adbc-shim/adbc.h" | sha256sum -c - && \
    gcc -O2 -Wall -Wextra -shared -fPIC -o /out/libadbc_driver_snowflake.so /src/adbc-shim/shim.c -ldl && \
    gcc -O2 -Wall -Wextra -o /tmp/selftest /src/adbc-shim/selftest.c -ldl && \
    /tmp/selftest /out/libadbc_driver_snowflake.so /src/adbc-shim/application_names.txt && \
    mkdir -p /tmp/stub && \
    gcc -O2 -Wall -Wextra -I/src/adbc-shim -shared -fPIC -o /tmp/stub/libadbc_driver_snowflake.real.so /src/adbc-shim/stub_driver.c && \
    ADBC_REAL_DRIVER=/tmp/stub/libadbc_driver_snowflake.real.so /tmp/selftest /out/libadbc_driver_snowflake.so /src/adbc-shim/application_names.txt

# The workspace manifests prod-deps installs from, with every release's version
# bump pinned out: nothing installs by the version (app takes the sdk as
# `workspace:*`). Its own stage so that prod-deps copies in only the pinned
# files: a release changes these manifests' versions, and a COPY of them
# straight into prod-deps would change its cache key there, before any step
# could pin them. The workspaces listed here match the builder's list, so the
# two resolve the same dependency versions.
FROM oven/bun:1.4.4-slim AS prod-manifests
WORKDIR /publisher
COPY packages/server/package.json ./packages/server/package.json
COPY packages/app/package.json ./packages/app/package.json
COPY packages/sdk/package.json ./packages/sdk/package.json
COPY scripts/set-version.mjs ./scripts/
RUN bun scripts/set-version.mjs 0.0.0 packages/*/package.json

# Production node_modules. Its own stage, on the plain bun base rather than
# base-deps, so its build cache is keyed on bun.lock, patches/, the prepared
# manifests, externals.ts and the prune script: the final stage copies the result
# with COPY --link, so the tree keeps its layer digest from one release to the
# next until one of those changes. An install in the final stage would
# sit after the dist/ copies and on top of base-deps (which APT_REFRESH rebuilds
# daily), so it would rerun, and its layer re-ship, on every release. The final
# stage ships only packages/server/package.json from the builder.
FROM oven/bun:1.4.4-slim AS prod-deps
WORKDIR /publisher
COPY package.json bun.lock ./
COPY patches/ ./patches/
COPY --from=prod-manifests /publisher/packages/ ./packages/
COPY packages/server/externals.ts ./packages/server/
COPY packages/server/scripts/prune-node-modules.ts ./packages/server/scripts/
# bun.lock is re-resolved for the three workspaces this stage carries, as the
# builder's `bun install` does, so versions match the builder's. Only the
# server's dependencies are installed (dist/app compiles in the Console's), and
# the prune, in the same RUN so no layer holds the full tree, keeps only the
# closure of externals.ts: all the bundle loads at run time. Locked: the builder
# installs into the same cache in parallel.
#
# Only the root node_modules leaves this stage. A workspace-local one (bun makes
# packages/<name>/node_modules when a dependency's version conflicts with the
# root's) would be left behind and fail the server at startup, so the install
# refuses to produce one.
RUN --mount=type=cache,target=/root/.bun/install/cache,sharing=locked \
    bun install --lockfile-only && bun install --production --filter @malloy-publisher/server && \
    if ls -d packages/*/node_modules >/dev/null 2>&1; then \
      echo "workspace-local node_modules the final stage would not copy:" packages/*/node_modules >&2; exit 1; \
    fi && \
    bun packages/server/scripts/prune-node-modules.ts /publisher/node_modules

# DuckDB extensions, baked with the same @duckdb/node-api the server runs: this
# stage is built FROM prod-deps, so it loads node-api from the pruned tree. Keyed
# on prod-deps' inputs and the bake script, so like prod-deps it ships as a layer
# that keeps its digest until a production dependency, externals.ts or the prune
# script changes; a bake in the server build would rerun, with new file
# timestamps, on every release. The bake is strict here: with this cache key a
# bake that skipped an extension would be reused by every later build, so any
# extension that fails to install fails the stage.
FROM prod-deps AS duckdb-extensions
# The bake downloads from extensions.duckdb.org over TLS, and bun:slim ships no
# CA certificates.
RUN apt-get update && apt-get install -y --no-install-recommends ca-certificates && \
    update-ca-certificates && \
    rm -rf /var/lib/apt/lists/*
COPY packages/server/scripts/bake-duckdb-extensions.js ./packages/server/scripts/
WORKDIR /publisher/packages/server
# Empty unless the build passes it: CI on Credible's runners passes their mirror of
# DuckDB's extension repositories (the bake script's header), and a release passes none.
ARG CI_DUCKDB_EXTENSION_MIRROR=""
RUN HOME=/root DUCKDB_BAKE_STRICT=1 bun scripts/bake-duckdb-extensions.js

# Builder stage
FROM oven/bun:1.4.4-slim AS builder
COPY --from=java-base /usr/lib/jvm /usr/lib/jvm
ENV JAVA_HOME=/usr/lib/jvm/java-21-amazon-corretto
ENV PATH=$JAVA_HOME/bin:$PATH
ENV NODE_ENV=production
WORKDIR /publisher

# Copy package files first for better layer caching
COPY package.json bun.lock api-doc.yaml ./
# patchedDependencies in package.json point at patches/; bun install refuses to
# run without the patch files, so they have to arrive before it does.
COPY patches/ ./patches/
COPY scripts/add-license-headers.mjs scripts/generate-api-client.mjs ./scripts/
COPY packages/server/package.json ./packages/server/package.json
COPY packages/app/package.json ./packages/app/package.json
COPY packages/sdk/package.json ./packages/sdk/package.json

# Install all workspace dependencies once (cached across builds). Locked: see
# prod-deps, which installs into the same cache in parallel.
RUN --mount=type=cache,target=/root/.bun/install/cache,sharing=locked \
    bun install

# The SDK build generates its API client with openapi-generator, whose npm wrapper
# downloads the generator's JAR (the version packages/sdk/openapitools.json names,
# ~32 MB, from the downloadUrl it names) the first time it runs. Fetched here, in a
# layer keyed on that file and the install above, so a build reuses it instead of
# downloading it again.
COPY packages/sdk/openapitools.json ./packages/sdk/openapitools.json
RUN cd packages/sdk && bunx openapi-generator-cli version

# Build SDK first
COPY packages/sdk/ ./packages/sdk/
WORKDIR /publisher/packages/sdk
RUN --mount=type=cache,target=/root/.bun \
    bun run build

# Build app
WORKDIR /publisher/packages/app
COPY packages/app/ ./
RUN --mount=type=cache,target=/root/.bun \
    NODE_OPTIONS='--max-old-space-size=4096' bun run build:server

# Build server. The bundle alone: the extensions the image ships come from the
# duckdb-extensions stage, so the bake that ends build:server-only is skipped.
WORKDIR /publisher/packages/server
# Read only by build.ts, so copied here rather than above bun install, where an
# edit to the admin spec would invalidate the dependency install layer.
COPY admin-api-doc.yaml /publisher/
COPY packages/server/ ./
# The version the image reports, written into the manifests here rather than in
# the checkout: the repository's read 0.0.0-dev, and a real version in the
# manifests copied above bun install would change that layer's cache key on
# every canary and release. The server bundle is the only build output that
# inlines it (src/version.ts), so nothing before this step depends on it. Empty
# in a local build, which keeps 0.0.0-dev.
ARG PUBLISHER_VERSION=""
COPY scripts/set-version.mjs /publisher/scripts/
RUN if [ -n "$PUBLISHER_VERSION" ]; then \
      bun /publisher/scripts/set-version.mjs "$PUBLISHER_VERSION" \
        /publisher/packages/server/package.json /publisher/packages/app/package.json \
        /publisher/packages/sdk/package.json; \
    fi
RUN --mount=type=cache,target=/root/.bun \
    bun run build:server-only:bundle

# The -dlt image (`--target dlt`): the dlt child that Publisher's runners talk to over a
# Unix socket. It is not Publisher: the parent stays on the default image. These stages sit
# before `final` because a build with no --target builds the LAST stage.
#
# uv by digest, in a build stage only: the runtime image has neither uv nor pip, so a run
# installs nothing. The lock is skills/dlt-sync/requirements.lock.txt (regenerate it with the
# REGEN command in skills/dlt-sync/scripts/dlt_lock_test.py); a hash that does not match fails
# this build.
FROM ghcr.io/astral-sh/uv:0.13.6@sha256:af22a52f5eafef3d78e551599d405c02df61919d18028f0cea8eda93bc9986d0 AS dlt-uv

FROM python:3.13.18-slim AS dlt-venv
COPY --from=dlt-uv /uv /usr/local/bin/uv
COPY skills/dlt-sync/requirements.lock.txt /tmp/requirements.lock.txt
# Bytecode is compiled here because the runtime tree is read-only.
RUN uv venv --python /usr/local/bin/python3 /opt/dlt/venv && \
    uv pip install --python /opt/dlt/venv/bin/python --require-hashes --no-deps --compile-bytecode \
    --no-cache -r /tmp/requirements.lock.txt && \
    chmod -R a-w,a+rX /opt/dlt/venv

FROM python:3.13.18-slim AS dlt
# Same refresh as base-deps. iptables (Debian's nft-backed one, which also ships ip6tables) is
# for a pod's init container, which runs it from this image to limit egress per user.
ARG APT_REFRESH=
RUN echo "apt refresh: ${APT_REFRESH:-not set}" && \
    apt-get update && apt-get upgrade -y && apt-get install -y --no-install-recommends \
    iptables && \
    iptables --version | grep -q nf_tables && ip6tables --version | grep -q nf_tables && \
    rm -rf /var/lib/apt/lists/*
COPY --from=dlt-venv /opt/dlt/venv /opt/dlt/venv
# pip and the wheel ensurepip carries are removed: nothing in this image installs anything,
# and the child sets UV_OFFLINE and PIP_NO_INDEX for itself (dlt_sync.py). The image sets no ENV.
# Root-owned and not writable, so nothing a child does can change what runs; the venv is
# locked down in its own stage so this one adds no second copy of it.
COPY --chmod=0555 skills/dlt-sync/scripts/dlt_sync.py skills/dlt-sync/scripts/dlt_sync_support.py skills/dlt-sync/scripts/dlt_sync_credentials.py /opt/dlt/skill/
COPY --chmod=0555 skills/dlt-sync/scripts/sources /opt/dlt/skill/sources
COPY --chmod=0444 skills/dlt-sync/requirements.lock.txt /opt/dlt/requirements.lock.txt
COPY --chmod=0755 docker/dlt/publisher-dlt-entrypoint docker/dlt/publisher-dlt-supervisor /usr/local/bin/
RUN python3 -m pip uninstall -y pip && rm -rf /usr/local/lib/python3.13/ensurepip && \
    find /opt/dlt/skill -name __pycache__ -prune -exec rm -rf {} + && \
    /opt/dlt/venv/bin/python -m compileall -q /opt/dlt/skill && \
    chmod -R a-w,a+rX /opt/dlt/skill
USER 10003:2000
# The child's own check that the sources the image carries load and the registry is sound, as the user and interpreter a run has.
RUN /opt/dlt/venv/bin/python -I /opt/dlt/skill/dlt_sync.py manifest > /dev/null
ENTRYPOINT ["/usr/local/bin/publisher-dlt-entrypoint"]
CMD ["/usr/local/bin/publisher-dlt-supervisor"]

# Final image
FROM base-deps AS final
WORKDIR /publisher

# Production-only deps, installed in prod-deps. --link so this layer does not
# depend on the base-deps layers beneath it, which rebuild daily: it keeps its
# digest until a dependency changes. Before the chown below, not after: a --link
# layer carries its own root-owned entry for /publisher, which would otherwise
# override the ownership that step gives the directory.
COPY --link --from=prod-deps /publisher/node_modules /publisher/node_modules

# The server runs as `bun` (uid 1000), not root; USER is set just before CMD so
# the build steps below still run as root. Every application file stays
# root-owned, so the server cannot modify one in place. The server root
# directory itself is owned by uid 1000, because publisher.db is created
# directly in it, and that lets the server rename aside and replace any of its
# top-level entries: the packages/ and node_modules/ directories. Such a change
# lasts as long as the container. Some storage drivers, Docker's default
# overlayfs among them, refuse to rename a directory that comes from an image
# layer; that limit belongs to the driver, not this image.
#
# publisher_data/ and ducklake_data/ are created here, owned by that user,
# because Docker seeds a new named volume from the image's directory, ownership
# included: a volume mounted on either on first run is writable without a
# chown. ducklake_data/ is the mount point for a DuckLake storage destination
# whose bucketUrl is a local path; the server writes there only when one is
# configured. These are the only mount points the image prepares; a new volume
# at any path the image lacks starts root-owned. A volume an older, root-run
# image already populated is not writable either. packages/server/README.docker.md
# covers both.
RUN mkdir -p /publisher/publisher_data /publisher/ducklake_data && \
    chown bun:bun /publisher /publisher/publisher_data /publisher/ducklake_data

# OCI image metadata — surfaces in `docker inspect`, registry UIs
# (Docker Hub / GHCR), and Docker Desktop. The description is kept short
# (some tools truncate at 80–120 chars); the `documentation` URL points
# at the root README's Docker section for build/run/mount-path details.
# `vendor` names Credible, which maintains Publisher, since the image's ms2data
# namespace does not. docker-image.yml's metadata step sets title, description,
# source, url and licenses over these at release, but no vendor, so it stays.
LABEL org.opencontainers.image.title="Malloy Publisher" \
    org.opencontainers.image.description="Open-source semantic model server for Malloy (REST :4000, MCP :4040)." \
    org.opencontainers.image.source="https://github.com/malloydata/publisher" \
    org.opencontainers.image.documentation="https://github.com/malloydata/publisher#docker" \
    org.opencontainers.image.licenses="MIT" \
    org.opencontainers.image.vendor="Credible"

# Copy built artifacts from builder
COPY --from=builder /publisher/packages/server/dist/ /publisher/packages/server/dist/
COPY --from=builder /publisher/packages/server/package.json /publisher/packages/server/package.json

# Carry over the DuckDB extensions baked in the duckdb-extensions stage. They
# live in ~/.duckdb/extensions/v<version>/, which the runtime engine reads at
# INSTALL/LOAD time -- so the server finds them on disk and skips the network
# fetch. The CLI (base-deps) and runtime engine are pinned to the same DuckDB
# version, so all agree on one dir. The bake ran as root, so its cache is under
# /root there; here it lands in the runtime user's home, owned by that user so an
# INSTALL at run time of an extension the bake did not cover can still write
# beside it. Numeric owner because --link copies without reading this image's
# /etc/passwd; --link so the layer keeps its digest across the daily base-deps
# rebuild.
COPY --link --from=duckdb-extensions --chown=1000:1000 /root/.duckdb/extensions /home/bun/.duckdb/extensions
# A --link layer carries its own entries for the parent directories, owned by
# the --chown above, which replace base-deps' /home (root) and /home/bun (mode
# 700). Put them back.
RUN chown root:root /home && chmod 0700 /home/bun

# The Snowflake extension is a wrapper over the ADBC Snowflake driver, and
# `INSTALL snowflake FROM community` does NOT bring it — the extension ships
# alone, the driver is a separate artifact. Without it the extension installs,
# LOADs and answers snowflake_version() perfectly well, and then every
# snowflake_query() fails at run time with "ADBC Snowflake driver
# (libadbc_driver_snowflake.so) not found".
#
# The driver is downloaded, verified and wrapped in the `adbc-driver` stage
# above; what arrives here is two files (ADBC-SHIM — without the shim it is the
# one upstream file under its own name):
#
#   libadbc_driver_snowflake.so       the shim (packages/server/adbc-shim/), which
#                                     forwards every call to the real driver,
#                                     sets the two statement options that bound
#                                     the driver's read-ahead, and sets the client
#                                     application name before each database init
#                                     (PUBLISHER_SNOWFLAKE_APPLICATION_NAME) — see
#                                     its README, including why the name outlives
#                                     the read-ahead issues the shim waits on
#   libadbc_driver_snowflake.real.so  the upstream driver, unmodified
#
# The shim finds the real driver beside itself, so both go wherever the
# extension is: the extension resolves the driver by calling dladdr on ITSELF and
# looking beside the loaded object, so the driver has to sit next to whichever
# snowflake.duckdb_extension the runtime actually loads. That directory is
# discovered rather than reconstructed from a platform string, and both are
# placed beside every snowflake extension in the shipped tree: the bake's and
# the CLI's (base-deps), which today share a directory.
#
# They are copied here, root-owned, rather than baked into the extensions layer:
# the server user cannot write into them in place (the directory is the server
# user's, so it could still rename one aside, as on main), and a rebuilt shim
# (the adbc-driver stage follows APT_REFRESH) re-ships these two files, not every
# extension. The driver is bind-mounted, so it lands beside the extension and
# nowhere else.
#
# The count-match is the verification — one shim and one real driver for EVERY
# extension directory, not "at least one somewhere": a pipeline's status is its
# last command's, so a copy that failed in a non-final loop iteration would
# otherwise pass. snowflake_version() cannot serve as a check, being a scalar
# that never touches the driver.
RUN --mount=type=bind,from=adbc-driver,source=/out,target=/tmp/adbc \
    find /home/bun/.duckdb/extensions -name snowflake.duckdb_extension -printf '%h\n' \
      | while read -r d; do cp /tmp/adbc/libadbc_driver_snowflake.so /tmp/adbc/libadbc_driver_snowflake.real.so "$d/"; done && \
    ext=$(find /home/bun/.duckdb/extensions -name snowflake.duckdb_extension | wc -l) && \
    shim=$(find /home/bun/.duckdb/extensions -name libadbc_driver_snowflake.so | wc -l) && \
    real=$(find /home/bun/.duckdb/extensions -name libadbc_driver_snowflake.real.so | wc -l) && \
    test "$ext" -gt 0 && test "$shim" -eq "$ext" && test "$real" -eq "$ext"

# ADBC-SHIM operator note. The shim is opt-in: with none of its three variables set it is a pure pass-through and
# the driver behaves exactly as upstream ships it. To bound how far the driver
# reads ahead of the consumer, set at deploy time:
#
#   ADBC_RESULT_QUEUE_SIZE=1        Arrow record batches buffered per result
#                                   stream (driver default 100). 1 keeps a slow
#                                   consumer — a CTAS into DuckLake on object
#                                   storage — from having the whole remaining
#                                   result resident: measured 3325 MiB → 286 MiB
#                                   on a 20M-row read, no measured cost to a
#                                   fast one.
#   ADBC_PREFETCH_CONCURRENCY       streams downloaded in parallel (driver
#                                   default 5). The throughput knob, not the
#                                   memory one — lowering it costs wall time.
#
# The shim also reads PUBLISHER_SNOWFLAKE_APPLICATION_NAME, the client application
# name every Snowflake session reports (a Snowflake partner's connection
# identifier; the server sets it on snowflake-sdk sessions too). Unset sets
# nothing. The driver reports it as "[ADBC][Go-<version>]<name>".
#
# Deliberately not defaulted here, like PUBLISHER_DUCKLAKE_*: an image upgrade
# must not change what the driver does until an operator asks it to.

# Runtime config
ARG DUCKDB_VERSION=1.5.5
ENV NODE_ENV=production
# Nobody starts an agent session inside the container, so the .mcp.json the
# server writes into its working directory could never be read. The git-working-
# tree guard that would normally cover /publisher cannot fire here, because
# .dockerignore excludes .git from the image. Left on, every boot would write a
# file into it, which matters to anyone bind-mounting a project at /publisher.
# Pass -e PUBLISHER_MCP_CONFIG_FILE_ENABLED=true to opt back in. Note the same
# effect is reachable by accident: `docker run -e PUBLISHER_MCP_CONFIG_FILE_ENABLED`
# with no value, or a Compose `environment:` entry with none, deletes this ENV
# when the host does not have the variable, which re-enables the write. The
# image uses the current names, so a plain boot logs no deprecation warning.
ENV PUBLISHER_MCP_CONFIG_FILE_ENABLED=false
# The logs store is off in the image, as it is everywhere by default: a
# container's filesystem is usually thrown away, and the store is readable by
# anyone who can reach the server. Set here as well so the image says so. A
# collector set with OTEL_EXPORTER_OTLP_ENDPOINT receives every event either
# way. Pass -e PUBLISHER_LOGS_ENABLED=true, with publisher_data on a volume,
# to keep them in the container.
ENV PUBLISHER_LOGS_ENABLED=false
# Every blocking DuckDB call runs on the runtime's native worker pool, which Bun
# sizes to the container's CPUs (4 on a 4-CPU pod), so it caps how many
# statements run at once across every DuckDB instance in the process. Mostly
# waiting statements (a catalog round trip, an object-storage read) want more:
# 16 leaves room for a storage destination's sessions beside package sandboxes
# and builds, at a thread count negligible against pids.max. Read once at
# process start, so it is set here, not by the server. See docs/deployment.md.
ENV UV_THREADPOOL_SIZE=16
ENV PATH="/home/bun/.duckdb/cli/${DUCKDB_VERSION}:$PATH"
# Set rather than left to USER, which derives HOME from /etc/passwd: run as
# `--user 0`, the server would otherwise resolve ~/.duckdb under /root and find
# none of the baked extensions.
ENV HOME=/home/bun
RUN mkdir -p /etc/publisher

# Trust the Amazon RDS root CAs so Postgres->RDS connections verify the server
# certificate out of the box. Node/Bun ignore the OS trust store and use their
# own bundled CA set, so NODE_EXTRA_CA_CERTS is the load-bearing knob (it appends
# to that set). Fetched at build (curl is in base-deps) rather than vendored, so
# there is no committed cert to keep fresh: a CA rotation is picked up on the next
# image build/release, and every consumer of this image (the worker, the
# SSH-bastion connection path) inherits the trust anchor without re-mounting a CA.
RUN curl -fsSL https://truststore.pki.rds.amazonaws.com/global/global-bundle.pem \
    -o /etc/ssl/certs/rds-global-bundle.pem
ENV NODE_EXTRA_CA_CERTS=/etc/ssl/certs/rds-global-bundle.pem
# Declare the runtime ports so `docker run -P` and Docker Desktop's
# port-preview surface them. The server listens on both (REST on 4000, MCP on
# 4040); this just makes them discoverable.
EXPOSE 4000 4040

# Healthy while liveness answers 200 and the server answers queries: `serving`,
# or `throttled`, where memory back-pressure refuses new package loads but
# queries are still answered. `initializing` and `draining` are not healthy.
# start-period covers a first boot that loads every configured package (the
# same 90 s as docker-compose.example.yml), so a slow start reads as
# "starting", not "unhealthy". The port follows PUBLISHER_PORT; a `--port`
# passed by overriding CMD is not seen here, so set PUBLISHER_PORT instead, or
# override the check.
# Liveness is the strict form: a container serves one deployment, so a DuckDB
# connection it cannot recover is worth a restart (docs/deployment.md).
# Docker and Compose act on this; Kubernetes ignores it and uses its own probes,
# where a pod shared by many tenants keeps the plain liveness probe.
HEALTHCHECK --interval=30s --timeout=5s --start-period=90s --retries=3 \
    CMD curl -fsS "http://127.0.0.1:${PUBLISHER_PORT:-4000}/health/liveness?strict=true" >/dev/null \
        && curl -fsS "http://127.0.0.1:${PUBLISHER_PORT:-4000}/api/v0/status" \
        | grep -Eq '"operationalState":"(serving|throttled)"' || exit 1

# Pass --root explicitly so the zero-arg bundled-default trigger
# in server.ts (added for `npx @malloy-publisher/server` UX) does NOT fire
# inside the production container. Without this, a Docker image launched
# with no mounted config would try to clone the bundled DuckDB samples
# from GitHub at startup, blowing past the docker_smoke_test 90s timeout.
# Operators that want a config provide it at /publisher/publisher.config.json
# (mount as volume) or override CMD with --config <path>.
#
# Numeric, not `bun`: Kubernetes' runAsNonRoot can only verify a numeric USER,
# and refuses to start an image whose USER is a name unless the pod also sets
# runAsUser.
USER 1000:1000
CMD ["bun", "run", "./packages/server/dist/server.mjs", "--root", "/publisher"]
