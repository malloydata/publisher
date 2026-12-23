---
"@malloy-publisher/server": patch
---

One model file that cannot be planned no longer costs the package its build plan

When planning one model file failed, or a published version refused a model file that did not compile, the whole package lost its build plan: nothing was built, every stored table was answered live, and `GET …/build-plan` answered 409. Now only that file's sources are left out. The plan lists the file in `omittedFiles`, with the reason `model_plan_failed` or `model_refused`, so a host retires nothing declared in it, and a stored source in another file built over one of its sources is refused rather than built from raw. A file a version refused stays refused until the version loads again, with a plan derived with it: a manifest bind no longer brings it back, and `POST …/versions/{v}/checks` with `mode: refused` does. The whole plan still fails when the file imports a file that plans a table, because a source in it could then be answered from a table it was not checked against, and when the failure is no one file's.

The package's `warnings` report both cases with a code: `build-plan-unavailable` when there is no plan, and `build-plan-incomplete` when a file was left out. Their severity is `error`, with `model` set to the file, except that the files a version refused are one `warn`, since `inputFindings` already reports them. The package still loads; `--check` fails for it. On a package with an `index.malloy` (or `explores`) they name only a published file and never quote the cause, which can name files the package hides; the server log names the file.
