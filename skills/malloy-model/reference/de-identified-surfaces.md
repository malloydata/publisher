<!--
Copyright (c) Credible Data Inc.
SPDX-License-Identifier: MIT
-->

# De-identified surfaces (Safe Harbor)

A surface a policy calls de-identified (HIPAA Safe Harbor, 45 CFR 164.514(b)) reads its patient and its dates through sources that declare the reductions once, never through hand-made copies on each surface:

- every date directly related to a person reduced to its year (`year(BIRTHDATE)`);
- age capped: `pick 90 when <age> > 89 else <age>`;
- geography reduced to the state and a three-digit ZIP, reporting the small-population three-digit areas as `'000'` by joining a list of them kept as data, not prose.

Classify each derivation (`#(classification) "phi.quasi_identifier"` for a year or a three-digit ZIP), keep identifiers internal on the de-identified source, and give the surface a `#(carries)` that omits the identifier class, so a join that brings one back refuses the load. `examples/clinical-records/deidentify.malloy` is the worked version.
