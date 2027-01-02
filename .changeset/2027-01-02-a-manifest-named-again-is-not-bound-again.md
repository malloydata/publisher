---
"@malloy-publisher/server": patch
---

Naming the manifest that a version already serves costs no bind

**[fix] `PUT …/versions/{version}/manifest` with the manifest that is bound already, its entries unchanged, answers at once.** Since 0.31.0 each such request loaded the version again beside the one that answers, and read every stored table's columns from its database. Now, as up to 0.30.0, it does neither. The top-level `builtAt` and the order of the entries do not count, and `boundManifestDigest` becomes that of the new bytes. It holds only after a bind that left nothing out and read every table. A manifest with an entry that is left out, for whatever reason, binds in full each time, and so does a request after a table could not be read or was found incompatible, after an edit of a connection or a storage destination, while an `#(extract)` of the version is refused or could not be planned, or one that also names a contract or a binding record.

**What it does not notice:** a stored table that was altered outside Publisher since the last bind. To have the tables read again, change an entry (a rebuilt table's entry is another one), restart the server, or clear the binding (`"manifestLocation": null`, which serves live meanwhile) and name the manifest again. A reload answers a published version unchanged, so it does not.

**What to do:** nothing.
