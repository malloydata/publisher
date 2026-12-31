#!/usr/bin/env bash
# Copyright (c) Credible Data Inc.
# SPDX-License-Identifier: MIT
#
# Download the Project FeederWatch raw data from the Cornell Lab of Ornithology and write it as
# three Parquet files the feederwatch and feederwatch-truth packages read:
#
#   data/observations.parquet   one row per species counted on one checklist
#   data/sites.parquet          one row per site per season, as the participant described it
#   data/species.parquet        one row per species code, with English and scientific names
#
# The data belongs to Project FeederWatch (Cornell Lab of Ornithology and Birds Canada) and its
# participants. It is never committed to this repository. See ../README.md for the credit line.
#
# Usage: scripts/fetch.sh [--all]
#   Default: the 2020-21 to 2023-24 seasons (one 102 MB download, about 30 seconds to convert).
#   --all:   every season since 1988-89 (seven downloads, 405 MB zipped, several GB unzipped).
#
# Needs curl, unzip and the DuckDB command-line tool (https://duckdb.org/docs/installation).
set -euo pipefail

BASE="https://cdn.feederwatch.org/data/202406"
HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
OUT="$HERE/data"
TRUTH_OUT="$HERE/../feederwatch-truth/data"

# File name and its size in bytes, as the May 2024 release published them. A size that does
# not match means the release changed, and the answer key's numbers would no longer hold.
RECENT="PFW_all_2021_2024_May2024_Public.csv.zip:101952310"
OLDER=(
  "PFW_all_1988_1995_May2024_Public.csv.zip:28939188"
  "PFW_all_1996_2000_May2024_Public.csv.zip:29565145"
  "PFW_all_2001_2005_May2024_Public.csv.zip:45950332"
  "PFW_all_2006_2010_May2024_Public.csv.zip:53675076"
  "PFW_all_2011_2015_May2024_Public.csv.zip:64781808"
  "PFW_all_2016_2020_May2024_Public.csv.zip:80585810"
)
SITES="PFW_count_site_data_public_May2024.csv:59067853"
SPECIES="PFW_spp_translation_table_May2024.csv:82931"

ALL=false
case "${1:-}" in
  "") ;;
  --all) ALL=true ;;
  *) echo "Usage: $0 [--all]" >&2; exit 2 ;;
esac

for tool in curl unzip duckdb; do
  if ! command -v "$tool" >/dev/null 2>&1; then
    echo "fetch.sh: '$tool' is not installed. Install it and run again." >&2
    exit 1
  fi
done

WORK="$(mktemp -d)"
trap 'rm -rf "$WORK"' EXIT

download() {
  local name="${1%%:*}" want="${1##*:}" got
  echo "Downloading $name"
  curl -fsSL --retry 3 -o "$WORK/$name" "$BASE/$name"
  got=$(wc -c <"$WORK/$name" | tr -d ' ')
  if [ "$got" != "$want" ]; then
    echo "fetch.sh: $name is $got bytes, expected $want. The FeederWatch release changed;" \
      "the answer key was derived on the May 2024 files." >&2
    exit 1
  fi
}

ZIPS=("$RECENT")
if $ALL; then ZIPS=("${OLDER[@]}" "$RECENT"); fi
for entry in "${ZIPS[@]}" "$SITES" "$SPECIES"; do download "$entry"; done
for entry in "${ZIPS[@]}"; do unzip -oq "$WORK/${entry%%:*}" -d "$WORK/obs"; done

# The site file covers every season since 1988; it is cut to the seasons the observations hold,
# so the two agree. The CSVs write a missing value as NA, and one row of the 2021-2024 file quotes a value that
# holds a comma, so DuckDB's automatic reader needs these options to read them.
OPTS="header=true, quote='\"', nullstr='NA', sample_size=-1"
mkdir -p "$OUT"
echo "Writing Parquet into $OUT"
# The paths go into SQL string literals: double any single quote, so a checkout under a path such as o'brien works.
Q_OUT=${OUT//\'/\'\'}
Q_WORK=${WORK//\'/\'\'}
duckdb -c "
  COPY (SELECT * FROM read_csv('$Q_WORK/obs/*.csv', $OPTS, union_by_name=true))
    TO '$Q_OUT/observations.parquet' (FORMAT parquet);
  COPY (SELECT * FROM read_csv('$Q_WORK/${SITES%%:*}', $OPTS)
        WHERE proj_period_id IN (SELECT DISTINCT PROJ_PERIOD_ID FROM '$Q_OUT/observations.parquet'))
    TO '$Q_OUT/sites.parquet' (FORMAT parquet);
  COPY (SELECT * FROM read_csv('$Q_WORK/${SPECIES%%:*}', $OPTS))
    TO '$Q_OUT/species.parquet' (FORMAT parquet);
"

# The truth package reads its own copy: Publisher copies a package directory when it installs
# it, so a link between the two would not survive.
if [ -d "$(dirname "$TRUTH_OUT")" ]; then
  mkdir -p "$TRUTH_OUT"
  cp "$OUT"/*.parquet "$TRUTH_OUT"/
fi

duckdb -c "
  SELECT 'observations' AS file, count(*) AS rows FROM '$Q_OUT/observations.parquet'
  UNION ALL SELECT 'sites', count(*) FROM '$Q_OUT/sites.parquet'
  UNION ALL SELECT 'species', count(*) FROM '$Q_OUT/species.parquet';
"
if ! $ALL; then
  echo "Expected 11063942 observations, 61382 site descriptions and 1092 species."
fi
