// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import path from "path";
import { setting } from "../setting";
import { integer, list, string } from "../types";

/** The dlt child a sync runs in: a command Publisher starts. */
export const sync = [
   setting({
      key: "sync.command",
      type: list({ ordered: true }),
      fileForbidden: true,
      description:
         "The argv of the dlt child a sync runs in, started per run with no shell; unset means no command.",
      notes: "Nothing starts a run of a sync yet; this is the transport's. The command Publisher starts as the dlt child of a sync: the program, then its arguments, as a list with no shell. Elements are trimmed and a blank one is dropped. A variable splits the list on commas, and so does a flag's value (repeat the flag for each element), so an element cannot contain a comma. Publisher writes one JSON line (the run's input) to the child's stdin, each secret named by the variable that holds it and never by value, closes stdin, and reads NDJSON events from its stdout; the child's stderr is discarded and its exit code is ignored. The child starts in its own process group with only `PATH`, `HOME`, `LANG`, `LC_ALL`, `TMPDIR`, `UV_CACHE_DIR`, `XDG_CACHE_HOME`, `HTTP_PROXY`, `HTTPS_PROXY`, `NO_PROXY`, `SSL_CERT_FILE` and `REQUESTS_CA_BUNDLE` from Publisher's environment, and one `DLT_SECRET_<n>` variable per secret of the sync, which holds the value. Cancelling a run sends the child SIGTERM; a child still running 10 seconds later is killed with its group. Run Python directly, not `uv run`, whose `uv` stays the child's parent. The child runs as Publisher's user and is not a sandbox. Refused on Windows. See [dlt-child-protocol.yaml](dlt-child-protocol.yaml). A variable and a flag only: never read from the config file (startup refuses a key there), so a push or a write cannot move it.",
      defaultText: "_unset_",
   }),
   setting({
      key: "sync.workDir",
      type: string(),
      default: (resolving) =>
         path.join(
            path.resolve(process.cwd(), resolving.get("root") as string),
            "publisher_data",
            ".sync",
         ),
      defaultText: "`<server root>/publisher_data/.sync`",
      fileForbidden: true,
      description:
         "Directory holding, per run of a sync, the source files the child reads and the Parquet it stages.",
      notes: "Where a run of a sync keeps its files, in three subtrees with one directory per (run, sync) in each. `sources/<run>-<sync>-<id>/` (mode 2750) holds a copy of the directory holding the sync's source file, minus every `secrets.toml` in a `.dlt` directory, every `.env` or `.env.*` file, and the directories `.git`, `.venv`, `__pycache__` and `node_modules`; it is written by Publisher before the child starts and is read-only to the child, and a tree over 50 MiB is refused. `staging/<run>-<sync>-<id>/` (mode 2770, inside a `staging` that is sticky, 3770) holds `out/`, where the child writes the Parquet it stages (the only place Publisher collects from), and `dlt/`, where dlt keeps its own files, both made by Publisher; the child must create what it writes group-writable (umask 002), so Publisher can remove it. `host/<run>-<sync>-<id>/` (mode 0700, owned by Publisher's user) is Publisher's alone: each staged object is moved there before it is read, as a rename (so the three subtrees must be on one filesystem), unless the child's file is owned by another user than Publisher's, when it is copied there byte for byte and the original removed, so that a descriptor the child kept cannot change what Publisher reads. At startup, with `sync.command` set, Publisher creates `sources` (2750), `staging` (3770) and `host` (0700) if missing, checks all three and the work directory itself, and removes what an earlier process left: all of `staging`, which the child writes, and in `sources` and `host` only a name of the shape a run makes (`<run>-<sync>-<id>`), so anything else there is left in place, logged, and stops every sync of the process, and with `sync.sourcesDir` inside or around this directory or the server root nothing is removed and every sync of the process is stopped, as the leftovers stay. A work directory or `sources` its group or others can write, a `staging` that is not group-writable and sticky or that others can write, a `host` that is not mode 0700 and owned by Publisher's user, or a subtree that is a symbolic link, is logged with the directory and its mode, and a run then fails while the rest of the server serves. The work directory's parent must not be writable by the child's group. A failed startup check or sweep holds every sync closed until the process restarts. A relative path is resolved against the working directory. A variable and a flag only: never read from the config file (startup refuses a key there), so a push or a write cannot move it.",
   }),
   setting({
      key: "sync.sourcesDir",
      type: string(),
      fileForbidden: true,
      description:
         "Directory of the Python source files a sync may run; unset means a run of a file source fails.",
      notes: "The operator-installed directory a sync's `<name>.py:<fn>` source is read from. A sync's `source` is `builtin:<name>` (a source the dlt child ships) or `<name>.py:<fn>` with no path separator; a push or a REST write never names a host path, and it is accepted whether or not this is set: a run of a file source with this unset, or with no such file in it, would fail `ingest-source-unavailable` (nothing starts one yet). A file in this directory runs as Python, as Publisher's user, so the directory must be operator-owned and read-only to Publisher's user, and lie outside the server root and `sync.workDir`, or whoever can write there can run code. Publisher checks this at startup (with `sync.command` set) and when it copies a source: a directory its group or others can write, one Publisher's user owns, one with a parent up to `/` that its group or others can write (a sticky `/tmp` included) or Publisher's user owns, or one that holds or lies in the server root or `sync.workDir` is logged and refused, as is any file or directory copied from it that its group or others can write or Publisher's user owns, and any link in the tree. A relative path is resolved against the working directory, as `sync.workDir`'s is. A variable and a flag only: never read from the config file (startup refuses a key there), so a push or a write cannot move it.",
      defaultText: "_unset_",
   }),
   setting({
      key: "sync.stagingMaxBytes",
      type: integer({ min: 1 }),
      default: 21_474_836_480,
      defaultText: "`21474836480` (20 GiB)",
      fileForbidden: true,
      description:
         "Most bytes a child may stage in one run before it fails the stream staging-full.",
      notes: "Sent to the child as `staging.maxBytes`: a child stops before staging past it and fails its stream with the code `staging-full`. It bounds the whole run's staging directory (staged objects and the child's scratch files, in bytes on disk), not one range. dlt normalizes a range beside its extracted files, so leave room for up to one range's normalized files beyond it. Publisher sums the whole directory, files the child never listed included, together with the copies it already holds for the run, before it copies each staged object, and stops the child past the bound. A variable and a flag only: never read from the config file (startup refuses a key there), so a push or a write cannot move it.",
   }),
];
