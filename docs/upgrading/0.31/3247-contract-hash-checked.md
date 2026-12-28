---
section: clients
breaking: yes
situation: A publish, manifest bind or reload that sends a `contractHash` with its `contractLocation`
before: the hash is not checked (0.30.1), or refused on a bind (0.30.0)
after: The server reads the file once and checks the hash, the sha256 of the file's bytes as 64 lower-case hex digits. Another hash answers 424 `CONTRACT_UNREADABLE` with `detail.reason` `hash_mismatch`, and nothing changes. A file that begins with a byte order mark is no contract (`format_unsupported`). A server that has the file of that hash reads nothing
action: send the `contractHash` that `GET …/versions/{versionId}/contract` answers, and store its `contractFile` byte for byte
check: Find clients that compute a `contractHash` themselves, and compare theirs with the sha256 of the stored file.
---
