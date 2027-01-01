// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/** Files over the table `orders` that compile, and that no load may serve: each with a part of why. */
export const REFUSED_FILES = {
   misspelled: [
      `#(materialise)
source: misspelled is warehouse.table('orders')`,
      "materialise",
   ],
   nearClass: [
      `source: near is warehouse.table('orders') extend {
   #(clasification) "phi.clinical"
   dimension: place is region
}`,
      "did you mean `#(classification)`?",
   ],
   freshness: [
      `#(freshness) max="1d"
source: promised is warehouse.table('orders')`,
      "Publisher has no `#(freshness)` annotation",
   ],
   carries: [
      `#(carries) ["none"]
source: leaks is warehouse.table('orders') extend {
   #(classification) "phi.clinical"
   dimension: place is region
}`,
      "carries",
   ],
   expression: [
      `##! experimental.sql_functions
source: two is warehouse.table('orders') extend {
   dimension: more is sql_string("'a'), (SELECT 'b'")
}`,
      "SELECT",
   ],
   unknownKey: [
      `#(materialize) bogus=1
source: named is warehouse.table('orders') -> { group_by: region }`,
      "bogus",
   ],
   nameOption: [
      `#@ persist name=bad
source: named is warehouse.table('orders') -> { group_by: region }`,
      "must be quoted",
   ],
   arrayJoin: [
      `##! experimental { array_queries givens }
#(secure)
given: ROLES :: string[]
#(authorize) 'clinician' in $ROLES
source: locked is warehouse.table('orders')
source: open_a is warehouse.table('orders') extend {
   view: v is { select: id, s is tags -> { extend: { join_one: l is locked on each = l.org_id } aggregate: x is l.ssn.max() } }
}`,
      "`l`",
   ],
   carriesThroughView: [
      `#(carries) ["none"]
source: seen is warehouse.table('orders') extend {
   #(classification) "phi.clinical"
   dimension: place is region
   #(classification) "none"
   dimension: k is id
}
query: shown is seen -> { select: place }`,
      "phi.clinical",
   ],
   settings: [
      `source: forbidden is duckdb.sql("SELECT * FROM duckdb_settings()")`,
      "duckdb_settings",
   ],
   databaseList: [
      `source: forbidden is duckdb.sql("SELECT * FROM pragma_database_list")`,
      "pragma_database_list",
   ],
   snapshots: [
      `source: forbidden is duckdb.sql("SELECT * FROM ducklake_snapshots('lake')")`,
      "ducklake_snapshots",
   ],
   metadataCatalog: [
      `source: forbidden is duckdb.table('__ducklake_metadata_lake.ducklake_metadata')`,
      "__ducklake_metadata_lake",
   ],
   secondStatement: [
      `source: forbidden is duckdb.sql("SELECT 1 AS a); COPY (SELECT 1) TO 'x.csv'; SELECT (1")`,
      "SELECT",
   ],
   separator: [
      `source: forbidden is duckdb.sql("SELECT 1 AS a -- hack: split on this")`,
      "separator",
   ],
   separatorInText: [
      `source: forbidden is duckdb.sql("SELECT '-- hack: split on this' AS a")`,
      "separator",
   ],
} as const;
