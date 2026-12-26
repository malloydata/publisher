<!--
Copyright (c) Credible Data Inc.
SPDX-License-Identifier: MIT
-->

## Project Committers

Our committers are the following GitHub accounts:

- lloydtabb
- mtoy-googly-moogly
- carlineng
- christopherswenson
- nachoarreola
- skokenes
- whscullin

## Developer Certificate of Origin

All new inbound code contributions must also be accompanied by a Developer
Certificate of Origin (http://developercertificate.org) sign-off in the source
code system that is submitted through a TSC-approved contribution process which
will bind the authorized contributor and, if not self-employed, their employer
to the applicable license.

Contributors sign-off that they adhere to these requirements by adding a
Signed-off-by line to commit messages.

Git has a -s command line option to append this automatically to your commit
message, for example:

```
$ git commit -s -m 'This is my commit message'
```

## Code Reviews

All submissions, including submissions by project members, require review. We
use GitHub pull requests for this purpose. Consult
[GitHub Help](https://help.github.com/articles/about-pull-requests/) for more
information on using pull requests. [REVIEW.md](REVIEW.md) is what a review checks,
for reviewers and for CodeRabbit, which comments when it has capacity and is advisory
([CLAUDE.md](CLAUDE.md#coderabbit)).

A draft pull request runs a quick CI tier: typecheck, lint and formatting, the
docs checks and the server unit tests. The component, integration, Playwright,
runtime, Docker, connection, image-scan and store-migration suites wait until
you mark it ready for review, which starts the full run; every push after that
runs it again. So keep a pull request a draft until its own review is done, and
mark it ready when you want the full tier. A draft cannot merge, and the merge
queue never relies on a draft run.

## Pull Request Titles and Release Notes

Give your pull request a [conventional commit](https://www.conventionalcommits.org)
title, such as `fix(server): answer 400 for a refused statement`. The title
becomes the commit on `main` and your change's line in the release notes; a `!`
before the colon marks a breaking change. A change that deserves more than a line
can add a changeset, a short note in `.changeset/`. [RELEASING.md](RELEASING.md)
explains both, and how a merged change reaches a release.

## How community contributions are handled

Thank you for contributing. Here is what to expect.

- **Review.** Your pull request is labelled `community` and a maintainer reviews it and decides whether it goes in, and into which release.
- **CI for fork PRs.** A maintainer approves the CI runs on a pull request from a fork, and secrets are never exposed to code from a fork. Lint, typecheck, unit tests and the full Linux suite run then. The real-warehouse tests and the Windows and macOS runs wait until the contribution is accepted and its code has been read.
- **Triage.** Within two business days you get a thank-you, a check of the DCO sign-off, and a short summary: what the change does, whether it is breaking, and what it still needs (tests, changeset, upgrade-guide row, docs).
- **A decision.** Within a week a reviewer decides: accept for the next release, accept for the next minor, request changes, or decline with the reason.
- **Start with an issue** for a change to behavior or design, so we agree on the approach before you write it. For code over a stored table, an extract or an input, read [the binding rule](docs/design/bindings.md) first.
- **We may finish it for you.** Maintainers may add the changeset, the upgrade-guide row, tests and docs. We push to your branch only if you allow maintainer edits and agree to it; otherwise we do it in a follow-up pull request that credits you.
- **Credit.** The release notes credit you, and when the release ships we comment on your pull request with the version that carries your change.
- **Sign-off.** Every commit needs a `Signed-off-by` line (`git commit -s`); see the Developer Certificate of Origin above.

## Code of Conduct

This project follows
[The Linux Foundation's Code of Conduct](https://lfprojects.org/policies/code-of-conduct/).

## Security

Report a security vulnerability privately rather than as a public issue.
[SECURITY.md](SECURITY.md) has the reporting form, what's in scope, and when filing in the open is
fine.
