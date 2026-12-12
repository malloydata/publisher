---
"@malloy-publisher/server": minor
---

A Publisher route note before a statement that declares two or more fields fails the load

**[breaking] A note on a route Publisher reads, written before a statement that declares two or more fields, joins or outputs, fails the load with the route's `-invalid` code.** In Malloy a note before a statement applies to every field the statement declares, so `#(classification) "pii"` above `dimension: email is …, phone is …` classified both fields, which is rarely what was meant and never visible in the text. This covers every route Publisher reads, `#(doc)` included (`doc-invalid`, `classification-invalid`, `column-invalid`, `index-invalid` and so on). It covers `dimension:`, `measure:`, `join_one:`, `join_many:`, `join_cross:`, `view:`, `rename:`, and a view's or query's `group_by:`, `select:`, `aggregate:`, `calculate:` and `nest:`, in a source, an `extend {}`, a view's body, a query source and a named query alike, and an `include` access list (`public:`, `private:`, `internal:`) that names two or more fields. The error reads "`#(classification) "pii"` before `dimension:` applies to all 2 fields it declares (email, phone); write it before each field". It is reported on load, publish, the dry run and `compile_model`.

These still load:

- A note before a statement that declares one field or join (`#(doc) "…"` above `dimension: x is …`, or above `join_one: users with user_id`).
- A note written on each field (`dimension:` then `#(index)` then `c is d`).
- A note before `source:`, `query:`, or a `view:` that declares one view.
- A note before an `include` access list that names one field (`#(classification) "none"` above `public: id`).

**What to do:** write the note before each field it is meant for:

```malloy
dimension:
  #(classification) "pii"
  email is user_email
  #(classification) "pii"
  phone is user_phone
```

See `docs/annotation-reference.md`.
