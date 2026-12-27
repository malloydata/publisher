# External pipelines: the child contract

> **Status: partly built, and no run uses it yet.** For dlt, the transport (`dlt.command`), the relay
> (`dlt_relay.mjs`) and the supervisor in the `-dlt` image are built and tested; nothing starts a run of a sync through
> them. dbt, and the rest of this page, is a design that does not ship. This page is the shared base for the
> pipelines Publisher runs out of process: dlt ingestion ([ingest](ingest-design.md)) and dbt
> ([dbt](dbt.md)). It holds what both kinds share: how Publisher starts a pipeline child, how the
> two talk, how a child receives secrets, how it is cancelled, and where it runs. Each kind's page
> holds only what is its own. Every name introduced here is pending
> until it is signed off.

## 1. What a pipeline child is

A **pipeline child** is a one-shot child process that Publisher forks for one pipeline run, and
that exits when the run ends. It runs a third-party Python tool (dlt, or Apache dbt-core) that
Publisher does not load into its own process. Publisher never imports the tool, never evaluates
the package's Python or Jinja in its own process, and never serves a query from the child.

A pipeline run is part of a build, like any other table Publisher builds: it has a plan entry, an
instruction, a run status and manifest entries in the shapes every other kind uses
([materialization architecture](materialization-architecture.md)). The run is started by whatever
starts builds: an on-demand run, the opt-in
[standalone scheduler](materialization.md#the-standalone-scheduler), or a host's control plane
through `buildInstructions`.

**Relayed, to confirm** (confirmed directly only that a hosted pipeline child needs
runner isolation; the rest of this page, the child contract of [§2](#2-the-child-contract)
included, is new in this design or carried from the ingest design's sketch, and is to confirm;
[§3](#3-one-origin-kind-for-pipelines)'s `#(pipeline)` annotation is decided):

- **Two kinds share one contract.** dlt ([ingest](ingest-design.md)) and dbt ([dbt](dbt.md)) run as
  pipeline children under this one contract. A third kind would join it, not add its own.
- **Always out of process.** A pipeline tool never runs in Publisher's own process, standalone or
  hosted.
- **Hosted dbt, only in a per-build runner.** Behind a host, a dbt child runs only inside a
  [build runner](build-runner.md), never on a serving worker ([§5](#5-where-a-child-runs)). Whether
  a dlt child does too stays open
  ([build runner, Decision 4](build-runner.md#9-open-decisions)).

## 2. The child contract

The contract between Publisher and a child. It is the same for every kind; a kind's request and
events add fields, never a second channel.

| Part | Rule |
| --- | --- |
| **Transport** | Publisher writes one JSON request to the child's stdin and closes it. The child writes its events to stdout. Nothing else is a channel: no socket, no file the two both poll, no callback URL |
| **Framing** | stdout is NDJSON: one JSON object per line, each with a `type` (`started`, `progress`, `node`, `finished` and the kind's own). A line that is not one JSON object with a known `type` fails the run, `pipeline-protocol-error`. The kind's wrapper keeps the tool's own logs off stdout (dbt's, for example, go to stderr: [dbt §2](dbt.md#2-the-dbt-child)). stderr is diagnostic only: Publisher never parses it. The dlt child's is discarded; a kind whose stderr Publisher keeps (a bounded tail, for operators) has every secret value Publisher set in the child's environment redacted from it first |
| **Secrets by environment-variable name** | The request names each secret by the environment variable that holds it, never by value. Publisher sets those variables in the child's environment from its own connection configuration. Publisher itself never puts a secret value on stdin, in a manifest or in a log it writes. It cannot stop the code a child runs from putting one in an event (below), so before it keeps or forwards an event, in every mode, it redacts from each field every secret value it set in the child's environment, as it does for stderr. (The dlt child is the exception: the host refuses an event whose field holds one, which loses the run, and discards its stderr. An OAuth2 `clientId`, and a `username` beside a `password`, are names there and not secrets, since paths and rows may hold them.) That catches a secret printed as is, not one the package encodes first: the guarantee is exact-value redaction, not that no secret can leave the child. A file a tool needs (dbt's `profiles.yml`) is written from those variables inside the child's private temporary filesystem, and only there ([dbt](dbt.md#2-the-dbt-child)). That protects the secret at rest, not from the code the child runs: a dlt source (Publisher's own) or the package's dbt macro runs in the same process and can read its environment, and print it. Where a tool offers secret variables it scrubs from its logs (dbt's `DBT_ENV_SECRET_*`), the kind uses them, and Publisher's own redaction of stderr is the second line |
| **Identity** | Where Publisher can switch users (a container, a build runner, or a Publisher started with the privilege to), the child runs under its own unprivileged user ID, not Publisher's. A standalone Publisher started with `npx` as an ordinary user cannot, and runs the child as itself; the other rules still hold. Either way the child has a working directory of its own and is given the package version to read. Only under its own user ID (or in a container or runner) is it kept to writing its own scratch space and the destinations its credential allows, and kept from reading Publisher's files, and only where this is true: `publisher.config.json` and every other file holding a connection credential are not readable by the child's user ID, through their file mode and owner or a container or runner mount that hides them. A mode that promises confinement checks this before it starts a child. Run as Publisher's own user, standalone, nothing enforces either: package code can read and write whatever that user can, `publisher.config.json` and any literal password in it included, which is Publisher's posture for package content generally ([security posture](security-posture.md)) |
| **Cancel** | Cancelling a run signals the child; the child stops at its tool's next safe point, reports `cancelled`, and exits. A child that does not exit within a grace period is killed. What a killed child leaves is the kind's to clean up ([§7](#7-open-decisions)) |
| **No free text** | Everything the child reports is structured: a code, a subject (a node, a stream, a table) and fields. A tool's own message may ride along in `detail`, which is operator-only, as the [check format](check-format.md#a-problem) defines it. No free text from a child reaches a reader, an agent or `get_context`, and none is parsed for meaning |
| **Exit** | The run's outcome is the child's last `finished` event, never its exit code: Publisher reads no exit code, and logs a non-zero one by its code for operators. A run Publisher cancelled settles as cancelled, the same state every cancelled run settles in ([build a materialization](materialization.md#build-a-materialization)), whether the child reported `cancelled` or was killed after the grace period. A child that ends without a `finished` event, or could not start for lack of resources, ends its own run's remaining pipeline nodes with `ingest-child-lost`, retryable: run-scoped, and the same for every kind and for a relay as for a direct child |

A hosted dlt child sits behind a relay that reaches the supervisor over an abstract socket serving only Publisher's
uid ([§5](#5-where-a-child-runs)); "no socket" still describes the channel between Publisher and what it starts.

**Why these rules.** A child runs code Publisher does not load (a dlt source Publisher ships,
never the package's; the package's dbt models and macros),
so Publisher treats its output as untrusted data. One channel in, one framed channel out, secrets
only by name, and nothing free-form crossing into what readers see, keeps that code from reaching
Publisher's own process or a reader's answer. Publisher's other credentials are kept from it only
where the child runs under its own user, which cannot read them; standalone, as Publisher's own
user, the child can read `publisher.config.json`, including any literal password in it.

## 3. One origin kind for pipelines

**Decided: one annotation, `#(pipeline)`.** A source a pipeline fills carries `#(pipeline)` with
exactly one tool key, checked at load: `dbt="…"` names a dbt node by its `unique_id`
(`#(pipeline) dbt="model.shop.orders"`), and `dlt="…"` names a source
Publisher ships (`#(pipeline) dlt="rest_api"`), whose settings are keys beside it ([ingest](ingest-design.md#2-declaring-a-stream)). A note with no tool key, or with both, fails the load.
Keys every tool shares (cadence, freshness, tests and the like) are defined once for the
annotation, not per tool; any shared key's name beyond what [dbt](dbt.md) and
[freshness](freshness.md) already describe is pending. `#(pipeline)` replaces
the reserved, unread dbt and ingest routes; reserving it and retiring those two with a
rewrite hint is a separate code change to the annotation registry.

**Decided** ([materialization architecture](materialization-architecture.md#open-decisions),
Decision 2): a pipeline is one origin kind, with a `runner` of `dbt` or `dlt`, and a pipeline run is
one more plan entry of its own package's run, built by the same run walk with no pass of its own. A
plan entry, an instruction, a run, a manifest entry, a status and a serve verdict for a pipeline are
the shapes every built table uses
([materialization architecture](materialization-architecture.md#the-principle)), with the
runner-specific fields under the runner's own key (for dbt, `dbt { relation, runId, manifestHash }`,
[dbt §4](dbt.md#4-plan-run-and-manifest)).

A pipeline run emits "new data arrived" once, at its end, as the batch
[inputs §6](inputs.md#6-drift-and-recovery) defines, through the one
[S6](dbt-roadmap.md#the-open-source-primitives) core.

## 4. Images

**Relayed, to confirm:** each kind has its own image variant, `-dlt` and `-dbt`, built on one Python base and speaking this one child protocol. The serving image
carries no Python pipeline tool. Each variant pins its tool and its dependencies by hash. The dbt
variant's adapters are in [dbt §2](dbt.md#2-the-dbt-child).

## 5. Where a child runs

- **Standalone.** Publisher forks the child on the same machine, under its own user ID
  ([§2](#2-the-child-contract)), and with the kind's image variant installed.
- **Hosted** (relayed, to confirm). A dbt child runs only in a per-build
  [build runner](build-runner.md#6-isolation), never on a serving worker; for a dlt child that is
  open ([build runner, Decision 4](build-runner.md#9-open-decisions)). The child holds only the
  credential for its own target connection; its egress reaches its origins and destinations only,
  including the endpoints those need beyond the query host (authentication, certificate-status
  checks, staging and result-download endpoints). Each kind's page says which hosts those are. The runner's
  isolation is the [build runner's Decision 4](build-runner.md#9-open-decisions).

  *A hosted realization (built for dlt, from the [ingest](ingest-design.md) design; no run uses it yet):* a host that runs the child
  in its own container, rather than switching users, keeps [§2](#2-the-child-contract) by a relay.
  - **The relay:** `dlt_relay.mjs`, which Publisher runs as the child through `dlt.command`. Publisher writes the
    request to its stdin, closes it, reads its stdout, and sets each secret in its environment.
  - **The supervisor:** `publisher-dlt-supervisor`, the `-dlt` image's `CMD`. The relay reaches it over an abstract
    Unix socket in the network namespace the two containers share, named by `DLT_SOCKET_NAME` (`@publisher-dlt-child`
    today), sending the named secrets in one frame ahead of the request. It serves only a peer whose `SO_PEERCRED` uid
    is `DLT_PARENT_UID` (Publisher's, 1000 today). Both variables come from the pod template, and the image sets
    neither. It accepts only the names the request lists, and starts the child with those secrets in its environment
    and the request on its stdin.
  - **What keeps a same-uid child from reaching another run:** the supervisor
    1. sets `PR_SET_DUMPABLE` to 0 before any child starts and never re-execs itself;
    2. binds before any child starts and holds one `SOCK_CLOEXEC` listener for its whole life, never rebinding;
    3. checks the peer's uid before it reads a byte;
    4. on every exit path of its own runs `kill(-1, SIGKILL)` and reaps until `ECHILD`, before the listener closes;
    5. after every run, and at start, removes what its uid owns in `/tmp`, in the pod-shared IPC and in the termination
       log, and before each child removes what its uid owns in that child's own staging directory. If anything owned
       survives, it refuses to start another child until a retry clears it. After every run it also makes the
       directories its uid owns under that staging directory group-writable (2770), deleting nothing, so that
       Publisher, in the group, can remove a run directory the child left even where the child made a subdirectory 0700.

    Three things are load-bearing and stated here so no change loses them. A connection queued behind a run dies with
    the listener, and no impostor outlives the namespace's teardown when PID 1 goes: the kernel kills every process of
    the namespace when its init exits, so an abrupt death of PID 1 leaves no process behind, and obligation 4 covers the
    supervisor's own exits. It can leave files: obligation 5's after-run step does not run, so a directory the child
    made 0700 in its staging stays until the pod is replaced ([deployment.md](deployment.md#the-dlt-child-image)). The step can
    also come too late: when Publisher kills the relay (the child broke the protocol, or outlived a cancel's grace), it
    empties the staging at once, while the supervisor may still be clearing `/tmp`. If the child left a 0700 directory, that
    clean-up fails, and the next run tries it again before it starts a child, refused, `ingest-staging-unreadable` (retryable), while it still fails. One child runs at a time per Publisher process, by the gate in `runChild`, so no relay is queued while a child runs.
    Its claims of staged objects finish before the gate is released, and its run's staging is emptied before then too; a
    run directory made early is emptied of the child uid's entries at its own start (the supervisor's start wipe, which
    takes only the request's own staging directory and what a child made directly in the staging root, never the run
    directory, its `dlt/` or its `out/`, which Publisher made).
    So no child reaches another sync's unclaimed objects, across runs and packages alike. And a child can
    lower PID 1's resource limits (`prlimit`), so the supervisor records every resource limit at start, sets each child's back to that snapshot (a child
    does not start if it cannot), and exits, which ends the container, if any is lower after a run; it exits too if `accept` keeps failing.
  - **Cancel:** the relay passes the signal on as a versioned cancel frame, after which the supervisor signals the
    child and its `finished` with `outcome: "cancelled"` comes back. When the cancel lands before the child starts, or
    the child ignores the signal and is killed, the supervisor closes with no `finished`, and Publisher settles the run
    as cancelled from its own signal. EOF from the relay means only that the relay is gone: the supervisor kills and
    reaps every process in the container before it closes the socket. Publisher reads no exit code: a run's outcome is
    its last `finished` event, and a child that ends without one, a relay that found no supervisor included, is `ingest-child-lost` (§2). The relay's exit code is
    for operators: 0 when the supervisor closed after taking the whole request, 1 for anything else.

  §2's "no socket" then covers the channel between Publisher and what it starts, and the socket is between two host
  processes. Both halves are built: the relay in Publisher's image, the supervisor in the dlt variant; no run uses them yet.

  Isolation between a build's syncs is by time, inside one pod; between builds it is the pod. Revisit when Kubernetes 1.36
  (pod user namespaces, stable) is the default on every cluster a host runs builds on: a per-run uid could then replace the
  time-based separation.

  **Threat model.** The pod is the isolation boundary between builds, and so between tenants, when the host runs each
  build in its own pod (`build-runner.md` Decision 4); a `-dlt` pod shared by builds has no boundary between them. Within a build, isolation
  between syncs is best-effort defense in depth against a compromised source library, since a run uses only
  Publisher's own sources. The full fix is per-run namespaces, at the user-namespaces revisit trigger above,
  or one pod per sync; it is not more supervisor code.

  **The relay's wire, version 1.** The relay is `bun /publisher/packages/server/dist/dlt_relay.mjs <socket>`, where a
  leading `@` in `<socket>` names an abstract socket (the supervisor's `DLT_SOCKET_NAME`, `@publisher-dlt-child` today,
  is `\0publisher-dlt-child` on the wire) and anything else is a filesystem path. It takes
  the request line from its stdin and each secret from the environment Publisher set, and writes to the supervisor
  newline-terminated lines, each written whole. What the supervisor sends back is copied to its stdout unchanged.

  ```text
  {"type":"env","v":1,"env":{"DLT_SECRET_0":"<value>"}}
  <the RunInput line, as Publisher wrote it>
  {"type":"cancel","v":1}
  ```

  - **Order.** The `env` frame is first and the request is second. A `cancel` frame follows the request, at any later
    time; a cancel that arrives before the request is complete is held until the request is sent. It is sent at most
    once.
  - **The `env` frame** names only the variables the request's `secrets` lists that match `^DLT_SECRET_[0-9]+$` and
    are set; an unlisted variable never crosses. The supervisor checks the names again against the request line.
  - **No half-close.** The relay never ends its side of the socket, so the end of the request is the end of its line.
    EOF from the relay means it is gone. A request that ends without a newline is sent with one.
  - **Back-pressure.** The relay stops reading the socket while its stdout reader is behind, so what waits is in the
    kernel and not in the relay.
  - **Versions.** A supervisor refuses a frame whose `v` it does not know, and the relay's `v` rises only for a change
    an older supervisor would misread.

## 6. The kinds

| Kind | Tool | Page | What it adds |
| --- | --- | --- | --- |
| Ingest | dlt | [ingest](ingest-design.md) | a source's streams landed in a DuckLake catalog, checked against the type before commit |
| dbt | Apache dbt-core | [dbt](dbt.md) | a dbt project's nodes built in the warehouse, in place or as generations |

The ingest page is owned by the ingest design.

## 7. Open decisions

**Decision 1 (open, for the maintainers): the cancel signal and grace period.** Which signal a
cancel sends first, how long the grace period is, and whether a host's lease
([build runner §5](build-runner.md#5-cancellation-and-lease)) replaces the signal in a runner.

**Decision 2 (open, for the maintainers): what a killed child leaves.** Who drops a killed child's
partial work: the kind's next run, the reclaimer, or the host. Each kind's page records its own
answer.

**Decision 3 (open, for the maintainers): the event names.** The `type` values above are a sketch.

**Decision 4 (open, for the maintainers): the write-confinement control.** [§2](#2-the-child-contract)'s
Identity row names the control that keeps credential files unreadable, but not the one that keeps
the child's writes to its scratch space and its credential's destinations (and off a writable
package directory or Publisher's own files). For each mode that claims confinement (a build runner,
a container, a privileged standalone Publisher), the control, and the check that it holds before a
child starts, are open. An ordinary standalone run enforces neither, as §2 says.

## Names

Every name on this page: the event `type`s, `pipeline-protocol-error`, the origin kind and its
`runner` values, and the image variants `-dlt` and `-dbt`.
