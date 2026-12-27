---
"@malloy-publisher/server": patch
---

Deleting a package forgets everything its versions held, as deleting one version does

**[fix] A whole-package delete now drops all of each version's in-memory state at once, timers included.** Deleting one version already forgot its host mark, binding record, verdicts and retries. Deleting the whole package forgot less: a version's final transient bind or rebind failure stayed recorded until the next `/status` read, and a failed manifest bind's retry record and a timed re-check's timer outlived it, so a version published again under the same id could inherit them. Each version now forgets its owner, binding record and verdicts, query re-check backoff, timed re-check and its carried attempt, bind attempts and transient retries, final or pending, when its package is deleted, and an unversioned package's own retries go with it. **What to do:** nothing.
