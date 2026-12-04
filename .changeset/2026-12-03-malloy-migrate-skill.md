---
"@malloy-publisher/skills": patch
---

A new skill, `malloy-migrate`, migrates a deployment's configuration and packages to a newer release

**[skills] `/malloy-migrate <version>`, run in the directory that holds a deployment's configuration and packages, checks them against every breaking change up to that release.** It reads the Publisher version the directory pins (a `package.json`, an `npx` command, an image tag), or asks. It lists every breaking change between that version and `<version>`, from the archived release notes and each later release's notes. Then it offers to make the edits its checks cover, one check at a time, changing nothing until you agree. It never calls a running server, reports settings by name and never by value, and says "could not check" for packages it cannot read, such as ones at a `gs://`, `s3://` or GitHub location or published through the API.

Using it is optional: every breaking change is still described in its release notes, and can be migrated by hand from there. Its checks cover the settings renamed in 0.15.0 and retired in 0.18.0, 0.18.7 and 0.18.8, `#(preaggregate)` and `#@ preaggregate` to `#(rollup)`, 0.18.8's package versions and `PATCH` refusal, and 0.18.9's skill sets and workflows. A breaking change no check covers is still listed, with where it shows.

It ships through the skills package and the scaffolder (`npx -y @malloy-publisher/skills@latest install`, or a new workspace from `create-malloy-package`), not as a prompt a Publisher server serves, since it works on a deployment's own files.
