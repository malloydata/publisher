---
section: authors
breaking: yes
situation: A package with a source or a query over a virtual source, `connection.virtual('…')`, which needs the `virtual_source` experiment
before: the version is published, and a query on that source fails
after: a new publish is refused with 424 `INPUTS_REFUSED` (`load-virtual-source`), with a finding that names each such source and its file, and nothing is published. A version published before keeps loading, and its other sources answer. A placement with `strict=false` is accepted
action: name the table with `connection.table('…')`, or `connection.table('…')::T` to keep a declared type, and publish a new version
check: Look for `.virtual(` in your model files.
---
