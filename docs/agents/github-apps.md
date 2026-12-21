# Agent GitHub App identities

Agents that run the release process act through two GitHub Apps of their own, so that the
maintainer's account means only the maintainer:

- the **author App** pushes branches and opens pull requests;
- the **reviewer App** posts review markers and comments, and merges into `release/*`; into `main`
  it only approves a reviewed head and adds it to the merge queue (section 7), never merges.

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
| Pull requests   | Read and write | Post review markers and review comments; merge into `release/*`; approve a reviewed head on `main` and add it to the merge queue (section 7).                                       |
| Merge queues    | Read and write | Add a PR to `main`'s merge queue (`enqueuePullRequest`). Grant it if the App form offers it; section 7's probe shows whether enqueueing needs it.                                   |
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
script reads both from the item). Run these in zsh or bash, from the directory the `.pem` files are
in:

```bash
printf 'add-generic-password -U -s publisher-author-app -a %s -X %s\n' \
  <author-app-id> "$(xxd -p <author-app>.private-key.pem | tr -d '\n')" | security -i
printf 'add-generic-password -U -s publisher-reviewer-app -a %s -X %s\n' \
  <reviewer-app-id> "$(xxd -p <reviewer-app>.private-key.pem | tr -d '\n')" | security -i
```

`security -i` reads the command from stdin, and `printf` is a shell builtin, so the key never
appears on a process's command line, where any user on the machine could read it with `ps`; `-X`
takes it as hex, and `-U` replaces an item that exists. The shorter forms do not work for a key:
`-w "$(cat key.pem)"` puts the key on the command line, and `-w` with no value prompts for one line,
while a PEM is many lines. Then check each one mints a token, without printing it:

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
a new key on the App's page, store it as above, check it mints, then delete the old key on the App's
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
  cannot push to the branch directly. Do not add the author App. **Require one approving review**
  (rule **Require a pull request before merging**, required approvals **1**). This is required, not
  optional: without it the author App could open a pull request, pass DCO and the checks, and merge
  it into `release/*` itself. The author App cannot approve a pull request it opened, so it cannot
  merge one; the reviewer App merges through its bypass. This is the maintainer's ruleset step.
- **DCO stays binding.** A bypass skips every rule in its ruleset, `DCO` included. So move the `DCO`
  required check out of `release-branches` into a new ruleset, `release-branches-dco` (target
  `release/*`, required check `DCO`, the same bypass list as today, without either App). A merge by the
  reviewer App then still needs the DCO App's pass.
- **`main-1`, `main-2`, `release-check`** (`main`): add neither App to a bypass list; section 7
  needs no bypass, only the reviewer App's approval. `main-2` requires a code-owner
  review and the merge queue, so no App can land anything on `main` that the maintainer did not
  approve, and the scripts refuse to try (section 5).
- **`release-tags`**: unchanged. Neither App can create a release tag.
- **New: `agent-branches`, so the reviewer App cannot push anywhere.** Its `Contents: write`, which
  merging needs, would otherwise let it push to any branch no ruleset covers, including an open pull
  request's head after it was reviewed, and then post a marker and merge that head. Create a branch
  ruleset, enforcement **Active**:
  - target: **include all branches**; exclude `main`, `release/*` (each has its own rulesets) and
    `gh-readonly-queue/**` (the merge queue's own branches);
  - rules: **Restrict creations**, **Restrict updates**, **Restrict deletions**;
  - bypass list, mode **Always**: the **Repository admin**, **Maintain** and **Write** roles (the
    maintainer and every collaborator who pushes branches today; a ruleset cannot name one person),
    the **author App**, and **Dependabot** (security updates are on, and it pushes `dependabot/*`
    branches). No other App pushes branches here today: the repository's recent push events are
    all people's, plus `github-merge-queue[bot]` on the excluded queue branches. In the service
    repository, check its own recent pushers the same way before applying it there.

  The **reviewer App is the one actor left refused.** This is the maintainer's to apply, after the
  Apps exist and before the switch is turned on. Then test it, in this order:
  1. **The reviewer App is refused.** Push a scratch branch with a reviewer token; it must fail
     with a ruleset violation:

     ```bash
     export GH_TOKEN=$(node scripts/release/app-token.mjs reviewer)
     git -c credential.helper= -c 'credential.helper=!gh auth git-credential' \
       push https://github.com/malloydata/publisher.git HEAD:refs/heads/scratch/reviewer-push-test
     unset GH_TOKEN
     ```

  2. **A Write-role colleague can still push.** Ask one to push a scratch branch, then delete it.
  3. **The author App can push.** Repeat step 1 with an `author` token; it must succeed. Delete
     the branch.

  **If step 1 succeeds,** the role bypass covered the App, and this ruleset cannot confine it. Do
  not turn the switch on. Remove the reviewer App's bypass from `release-branches` and use the
  merge-queue design instead: the reviewer App drops to `Contents: read`, so it cannot push or merge
  at all, and its only power is the review marker. `release/*` gets a merge queue and a required
  `Review marker` check. Like `merge-queue-dco.yml`, a workflow on `merge_group` passes that check
  only when the queued pull request's head carries a pass marker from the reviewer App or a
  maintainer naming that head. The author App or the maintainer adds pull requests to the queue,
  and GitHub merges them. That needs the new workflow and a `merge-when-green.mjs` that enqueues
  instead of merging; neither is built yet.

- **New: `other-tags`, so no App can create tags outside `release-tags`.** Create a tag ruleset,
  enforcement **Active**: target **include all tags**, excluding `release-tags`' own patterns
  (`v*` and `@malloy-publisher/*`); rules **Restrict creations**, **Restrict updates**, **Restrict
  deletions**; bypass list, mode **Always**: the **Repository admin** role and the release App that
  `release-tags` already lets through (the release workflow's). Extending `release-tags` to all tags
  would be simpler, but it would also stop admins from creating any tag.

## 5. The allowlist and the switch

[`scripts/release/agent-identities.json`](../../scripts/release/agent-identities.json) is the
allowlist the scripts read:

```json
{
  "authorApp": "publisher-agent-author",
  "reviewerApp": "publisher-agent-reviewer",
  "maintainers": [{ "login": "kylenesbit", "id": 148360916 }]
}
```

Apps by slug, maintainers by GitHub user id (the login is only a label: a login can be renamed and
then registered by someone else); all of it public anyway, and never an App id. With `PUBLISHER_AGENT_IDENTITY=apps`
in an agent's environment, [`identities.mjs`](../../scripts/release/identities.mjs) gives the scripts:

- **Review markers** count only from the reviewer App's bot or a listed maintainer, matched by id
  (`trustedMarkerAuthor`). REST names the bot `<slug>[bot]`, which no person can register; GraphQL
  and `gh pr view --json` name it `<slug>`, which a person can register, so that form counts only
  when the author is a `Bot`. `prComments(gh, pr)` reads a pull request's comments with that type and each author's id.
  The App's comments carry the association `CONTRIBUTOR`, not `MEMBER`, so a check that requires a
  member's association or write permission must take this allowlist instead when the switch is on.
- **Merges** run `gh` with the reviewer App's token (`mergeEnv(base)`) into `release/*` only; a
  merge into `main` or any other branch throws, because it is the maintainer's.
- **Before a merge**, `assertHeadNotPushedByReviewer(pr, { gh, head })` reads the pull request's
  timeline and refuses a head the reviewer App force-pushed (`head_ref_force_pushed`) or authored or
  committed (`committed`), or a head the timeline does not list.
- **Any other `gh` call** can run as either App with `ghEnv("author" | "reviewer")`.

`merge-when-green.mjs` merges into `release/*` with `mergeEnv`; into `main` it keeps the
maintainer's login and `--admin` until section 7's second switch is set. The landing and branch
scripts (`merge-when-green.mjs`, `landing-report.mjs`, `branch-watch.mjs`) are being
changed in those pull requests, so the calls above are wired in there, not here.

Turn it on only after sections 1 to 4: set `PUBLISHER_AGENT_IDENTITY=apps` in the environment the
agents run with. Turn it off by unsetting it.

### What remains after all of this

- **Agents can still use the maintainer's own login.** They run as the maintainer's macOS user, so
  they can reach the `gh` login and the Keychain items. The Apps make every script action land under
  the right name and inside the rulesets; keeping an agent from the maintainer's login at all would
  take running agents without those credentials.
- **The timeline check is a check, not the control.** An ordinary push names no pusher on the
  timeline, and a commit's git author and committer are whatever the pusher wrote, so
  `assertHeadNotPushedByReviewer` catches the reviewer App's own bot identity and its force-pushes,
  not a push dressed as someone else. What keeps the reviewer App from pushing is `agent-branches`.
  Until that ruleset is applied, the reviewer App can push unreviewed code to a pull request's
  branch and merge it into `release/*`.
- **Bypass is by role.** Every admin, maintainer and writer bypasses `agent-branches`, and every
  admin bypasses the release rulesets, as today. The confinement of the reviewer App rests on
  GitHub not counting an App as holding a role, which step 1 of the test checks.
- **A head pushed after review.** The author App may push to a pull request after its review; the
  marker names the head it reviewed, so the merge script refuses the new head until it is reviewed.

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

## 7. Merging into `main` through the merge queue

`main-2` requires one approval, a code owner's review on a code-owned file, resolved threads and the
merge queue. With the Apps on, the reviewer App's approval is that one approval, so an agent's PR
into `main` goes through the queue with no `--admin`. Set both switches in the agents' environment:

```bash
PUBLISHER_AGENT_IDENTITY=apps PUBLISHER_AGENT_MAIN_MERGE=queue
```

`merge-when-green.mjs` then, for a PR into `main` ([`merge-queue.mjs`](../../scripts/release/merge-queue.mjs)):

1. waits for `main`'s required checks at the pinned head, as before;
2. needs the independent review marker `<!-- review: pass @<sha> tier: <tier> -->` at the head, at
   no lower tier than `review-tier.mjs` computes from the diff, and the agent security review marker
   on a security path or a high-tier change, each from the reviewer App or a maintainer by user id;
3. on a code-owned file, needs the code owner's GitHub review on the head. CODEOWNERS names people,
   and no App can be a code owner, so the "Maintainer review … approved at head" comment does not
   meet the ruleset here;
4. as the reviewer App, approves the head (a review with `commit_id` set to it) and adds the PR to
   the queue with `enqueuePullRequest` and `expectedHeadOid`, so GitHub refuses a head that moved;
5. waits until the queue merges the PR (exit 0) or drops it (held, exit 1), or `--wait-timeout`.

A landing, `release/<minor>` into `main`, merges as a merge commit, which the squash-only queue
cannot make: it stays the maintainer's. So do PRs under `.github/workflows/`, which neither App can
write. `PUBLISHER_AGENT_MAIN_MERGE=queue` without `PUBLISHER_AGENT_IDENTITY=apps`, or any other value,
stops the script before it reads a PR. Unset it to go back to the maintainer's `--admin` merge.

**Approvals that outlive a push.** `main-2` neither dismisses stale approvals nor requires approval
of the most recent push, so GitHub keeps counting the App's approval after a later push. The script
never enqueues a head it did not approve, but a person who enqueues the PR later could. Turn on
**Require approval of the most recent reviewable push** in `main-2` before the second switch.

**Probe before the switch.** On a docs-only PR the author App opened, with a review marker at its
head:

```bash
GH_TOKEN=$(node scripts/release/app-token.mjs reviewer) \
  gh api -X POST repos/malloydata/publisher/pulls/<n>/reviews -f commit_id=<head> -f event=APPROVE
gh pr view <n> --json reviewDecision            # APPROVED: the App's approval counts
PUBLISHER_AGENT_IDENTITY=apps PUBLISHER_AGENT_MAIN_MERGE=queue \
  node scripts/release/merge-when-green.mjs <n>  # QUEUED, then MERGED by the queue
```
