# Agent GitHub App identities

Agents that run the release process act through two GitHub Apps of their own, so that the
maintainer's account means only the maintainer:

- the **author App** pushes branches and opens pull requests;
- the **reviewer App** posts review markers and comments, and merges into `release/*`, never `main`.

Both are installed on `malloydata/publisher` and on the service repository. The release scripts use
them only when `PUBLISHER_AGENT_IDENTITY=apps` is set in the agent's environment; unset, nothing
changes. This guide is the setup, in the order to do it. It names no App id and no key: those stay
on the maintainer's machine.

## 1. Create the two Apps

Create each under **Settings → Developer settings → GitHub Apps → New GitHub App** of the account
that will own it.

| Field                            | Author App                     | Reviewer App               |
| -------------------------------- | ------------------------------ | -------------------------- |
| Name (its slug is the bot login) | `publisher-agent-author`       | `publisher-agent-reviewer` |
| Homepage URL                     | the publisher repository's URL | the same                   |
| Callback URL, Setup URL          | empty                          | empty                      |
| Request user authorization       | off                            | off                        |
| **Webhook → Active**             | **off**                        | **off**                    |
| Where can this App be installed? | Any account (see below)        | Any account                |

**Webhook off.** Nothing listens for events; the scripts call the API when they run. With no
webhook there is no URL to secure and no event payload leaving GitHub.

**Installable by any account.** The two repositories are in different organizations, and an App
installable "only on this account" cannot be installed on the other one. "Any account" lets another
account install the App on its own repositories, which gives the key holder access to those
repositories, not anyone access to ours. The App is not listed on the Marketplace. Creating each App
twice, once per organization, is the alternative; the token script handles either, because it looks
up the installation by repository.

If you choose other names, put their slugs in
[`scripts/release/agent-identities.json`](../../scripts/release/agent-identities.json) (section 5).

### Permissions

Repository permissions only; every organization and account permission stays at **No access**.
GitHub has no permission that allows commenting but not approving, or approving but not merging:
`Pull requests: write` carries all three, and merging needs `Contents: write` as well. So the split
between the two Apps is enforced by the rulesets (section 4) and by the scripts, which accept review
markers only from the reviewer App (section 5); the permissions below are the least each App's work
needs.

**Author App**

| Permission      | Access         | Why                                                                                                                                      |
| --------------- | -------------- | ---------------------------------------------------------------------------------------------------------------------------------------- |
| Contents        | Read and write | Push the agent's own branches. The rulesets keep it off `main`, `release/*` and the release tags, which it is not in the bypass list of. |
| Pull requests   | Read and write | Open and update its pull requests, reply on review threads, comment on them.                                                             |
| Checks          | Read-only      | Watch its pull request's check runs (`watch-ci.mjs`); the service repository is private, so reading them needs the grant.                |
| Commit statuses | Read-only      | The same, for checks reported as statuses.                                                                                               |
| Actions         | Read-only      | Read a failed job's log to fix it.                                                                                                       |
| Metadata        | Read-only      | Required by GitHub for every App.                                                                                                        |

**Reviewer App**

| Permission      | Access         | Why                                                                                                                                                                                 |
| --------------- | -------------- | ----------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| Contents        | Read and write | Required to merge a pull request: GitHub has no merge-only permission. The rulesets confine it: it bypasses only `release-branches`, and only for pull requests, so it cannot push. |
| Pull requests   | Read and write | Post review markers and review comments; merge into `release/*`.                                                                                                                    |
| Issues          | Read and write | Comment on issues (flake issues, the release tracking issue's digest) and set labels.                                                                                               |
| Commit statuses | Read-only      | Read the required checks at the head before merging.                                                                                                                                |
| Checks          | Read-only      | Read the check runs at the head, `DCO` among them.                                                                                                                                  |
| Actions         | Read-only      | Read a failed job's log when reviewing.                                                                                                                                             |
| Metadata        | Read-only      | Required by GitHub for every App.                                                                                                                                                   |

**Not granted, on purpose:**

- **Workflows.** Neither App can push or merge a change under `.github/workflows/`; GitHub refuses
  it. Those files are security paths and code-owned, so a pull request that touches one is pushed
  and merged by the maintainer.
- **Administration, Secrets, Variables, Environments, Pages, Deployments**, and every organization
  permission. No agent changes repository settings, rulesets or secrets.
- **Actions: write** (re-running jobs). `branch-watch.mjs` re-runs a known flake's failed jobs; until
  that is granted to the reviewer App, the re-run uses the maintainer's login.

## 2. Install them

From each App's page, **Install App**:

- on `malloydata`: **Only select repositories** → `publisher`;
- on the service repository's organization: **Only select repositories** → the service repository.

An organization owner approves each installation. Nothing else is selected: a token the script mints
is further scoped to the one repository it was asked for.

## 3. Store each private key in the Keychain

On each App's settings page, note its **App ID** and **Generate a private key**; the browser
downloads a `.pem`. Store each in the login Keychain, with the App id as the item's account (the
script reads both from the item):

```bash
security add-generic-password -s publisher-author-app   -a <author-app-id>   -w "$(cat ~/Downloads/<author-app>.private-key.pem)"
security add-generic-password -s publisher-reviewer-app -a <reviewer-app-id> -w "$(cat ~/Downloads/<reviewer-app>.private-key.pem)"
```

Add `-U` to replace an item that exists. The key is on that one command line while it runs, so run
it when no one else is logged in to the machine. Then check each one mints a token, without printing
it:

```bash
node scripts/release/app-token.mjs author   >/dev/null && echo author ok
node scripts/release/app-token.mjs reviewer >/dev/null && echo reviewer ok
node scripts/release/app-token.mjs reviewer --repo <owner>/<service-repo> >/dev/null && echo service ok
```

Then delete the downloaded files, and make sure no copy is left:

```bash
rm ~/Downloads/<author-app>.private-key.pem ~/Downloads/<reviewer-app>.private-key.pem
mdfind -name private-key.pem    # expect nothing; empty the Trash if it lists one there
```

Never commit a key, paste it into a chat, or put it in a `.env`. If one leaks, or to rotate: generate
a new key on the App's page, store it with `-U`, check it mints, then delete the old key on the App's
page.

**What the Keychain protects.** The item is readable, without a prompt, by `security` running as
your user, which is how agents mint tokens. So the key is as safe as your login session, no safer;
what it removes is a key file on disk and a token in a log.

**Elsewhere (Linux, a sandbox).** Where there is no Keychain, the script reads
`PUBLISHER_AUTHOR_APP_KEY_PATH` and `PUBLISHER_AUTHOR_APP_ID` (and `PUBLISHER_REVIEWER_APP_…` for the
reviewer). Keep that file mode `600` and outside any repository.

### The token script

`node scripts/release/app-token.mjs <author|reviewer> [--repo owner/name]` signs an App JWT (RS256,
expiring in 9 minutes), finds the App's installation on the repository, mints an installation token
scoped to that repository (it lasts an hour), and prints it to stdout and nowhere else:

```bash
GH_TOKEN=$(node scripts/release/app-token.mjs author) gh pr create --draft …
```

`--repo` defaults to `GH_REPO`, then `malloydata/publisher`. It exits `0` with a token, `1` when
GitHub refuses, `2` when there is no key or the arguments are wrong, with a one-line reason on
stderr that never holds a token or key. Scripts that import
[`identities.mjs`](../../scripts/release/identities.mjs) keep tokens in memory only.

To push as the author App, give git the token through `gh`'s credential helper rather than in a URL,
so it never lands in `.git/config` or a shell history:

```bash
export GH_TOKEN=$(node scripts/release/app-token.mjs author)
git -c credential.helper= -c 'credential.helper=!gh auth git-credential' \
  push https://github.com/malloydata/publisher.git HEAD:refs/heads/<branch>
```

## 4. Change the rulesets, after the Apps exist

In **Settings → Rules → Rulesets** of each repository:

- **`release-branches`** (`release/*`): add the **reviewer App** to the bypass list, with bypass mode
  **For pull requests only**, so it can merge a reviewed pull request whose CI runs on the push, and
  cannot push to the branch directly. Do not add the author App.
- **DCO stays binding.** A bypass skips every rule in its ruleset, `DCO` included. So move the `DCO`
  required check out of `release-branches` into a new ruleset, `release-branches-dco` (target
  `release/*`, required check `DCO`, the same bypass list as today, without either App). A merge by the
  reviewer App then still needs the DCO App's pass.
- **`main-1`, `main-2`, `release-check`** (`main`): add neither App. `main-2` requires a code-owner
  review and the merge queue, so no App can land anything on `main` that the maintainer did not
  approve, and the scripts refuse to try (section 5).
- **`release-tags`**: unchanged. Neither App can create a release tag.

Optional, stricter: set `release-branches` to require one approving review. The reviewer App
bypasses it; the author App cannot approve the pull requests it opened, so it could not merge into a
release branch even when the required checks pass.

## 5. The allowlist and the switch

[`scripts/release/agent-identities.json`](../../scripts/release/agent-identities.json) is the
allowlist the scripts read:

```json
{
  "authorApp": "publisher-agent-author",
  "reviewerApp": "publisher-agent-reviewer",
  "maintainers": ["kylenesbit"]
}
```

Slugs and logins only, which are public anyway; never an App id. With `PUBLISHER_AGENT_IDENTITY=apps`
in an agent's environment, [`identities.mjs`](../../scripts/release/identities.mjs) gives the scripts:

- **Review markers** count only from the reviewer App's bot or a listed maintainer
  (`trustedMarkerAuthor`). REST names the bot `<slug>[bot]`, which no person can register; GraphQL
  and `gh pr view --json` name it `<slug>`, which a person can register, so that form counts only
  when the author is a `Bot`. `prComments(gh, pr)` reads a pull request's comments with that type.
  The App's comments carry the association `CONTRIBUTOR`, not `MEMBER`, so a check that requires a
  member's association or write permission must take this allowlist instead when the switch is on.
- **Merges** run `gh` with the reviewer App's token (`mergeEnv(base)`) into `release/*` only; a
  merge into `main` or any other branch throws, because it is the maintainer's.
- **Any other `gh` call** can run as either App with `ghEnv("author" | "reviewer")`.

Turn it on only after sections 1 to 4: set `PUBLISHER_AGENT_IDENTITY=apps` in the environment the
agents run with. Turn it off by unsetting it.

What the switch does not do: agents running as your macOS user can still reach your own `gh` login.
The Apps make every script action land under the right name and inside the rulesets; keeping an
agent from using your login at all would take running agents without your credentials.

## 6. DCO with an App pushing

The `DCO` check is the DCO GitHub App's ([dcoapp/app](https://github.com/dcoapp/app), `lib/dco.js`).
For each commit of a pull request it requires a `Signed-off-by:` trailer whose name and email match
the commit's git author or committer. It never looks at who pushed the commit or opened the pull
request. It skips merge commits, and it skips a commit whose author email belongs to a GitHub `Bot`
account, requiring no sign-off from it.

So agent commits keep the maintainer as the git author and carry the maintainer's sign-off, as today:

```text
Signed-off-by: Kyle Nesbit <kjnesbit@ms2.co>
Co-Authored-By: Claude Opus 5.5 <noreply@anthropic.com>
```

The maintainer is the legal signer of the Developer Certificate of Origin for these changes; the
author App only transports them, so the check passes exactly as it does today. Do not make the App's
bot the git author: the DCO App would skip the commit, and the record would lose its signer. The
commit GitHub writes when the reviewer App squash-merges is not checked again; the check gated the
pull request's own commits.

A pull request opened by the author App can now be approved with an ordinary GitHub review by the
maintainer, who is no longer its author; the "Maintainer review … approved at head" comment
that stood in for that while agents opened pull requests from the maintainer's account keeps working.
