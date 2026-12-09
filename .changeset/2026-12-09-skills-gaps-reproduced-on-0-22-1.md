---
"@malloy-publisher/skills": patch
---

Five skill gaps fixed, each reproduced on Publisher 0.22.1

- malloy-model: exporting a source needs a direct import of the file that defines it; a private
  joined field makes the whole join private, and `public: *` publishes internal columns.
- malloy-gotchas-modeling: a number cast to text keeps ".0" in DuckDB; cast to an integer first.
- malloy-discover: a raw table is not queryable until a source declares and exports it, and raw SQL
  functions work in a model but not in a one-off query.
- malloy-reports: a report over a gated source imports its givens, and the report route takes the
  file name with `.malloy`.
- malloy-html-data-apps: the data-app kit sends givens with every query and caches per set of
  givens (kit 1.1.0). A block's info mark describes the answer for the givens in force, so it never
  shows another caller's served-from or timing.
