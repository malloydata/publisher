---
"@malloy-publisher/server": minor
---

A version that refused a model file keeps the build plan of its other files

When a published version refused a model file that did not compile, the whole version lost its build plan: nothing was built, every stored table was answered live, and `GET …/build-plan` answered 409. Now only the refused file is left out. The plan lists it in `omittedFiles` with the reason `model_refused`, so a host retires nothing declared in it, and `warnings` carry one `build-plan-incomplete` entry. The refused file, and any file that imports it, stays refused until the version loads again, with a plan derived with it: a manifest bind no longer brings it back, and `POST …/versions/{v}/checks` with `mode: refused` does.

A file that compiles but cannot be planned still costs the package its whole plan. That is now an error, `build-plan-unavailable`, with `model` set to the file, where it was a warning, so `--check` fails for it; the package still loads. On a package with an `index.malloy` (or `explores`) it names only a published file and never quotes the cause, which can name files the package hides; the server log names the file.

What to do: run the new version's `--check` on the packages your CI checks, and fix the file it names. To serve a refused file again once it compiles, send that `checks` request, or restart. A client that reads `warnings` by severity must not take this error for a package that failed to load.
