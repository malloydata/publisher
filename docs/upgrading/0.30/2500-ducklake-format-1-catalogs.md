---
section: operators
breaking: no
situation: A macro that SQL of your own creates in a DuckLake catalog made on 0.29.x or older (format 1.0)
before: a parameter of a nested type and a default that is not a plain constant are accepted
after: DuckDB 2.0's DuckLake refuses both in a 1.0 catalog. Compaction of such a catalog still leaves files from before a column was added apart from later ones, as on 0.29.x
action: write a macro's default as a constant, and take a nested value apart inside its body
---
