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
         "Directory holding, per run of a sync, the Parquet the child stages and the host's own copies of it.",
      notes: "Nothing starts a run of a sync yet; this is the transport's. Where a run of a sync keeps its files, in two subtrees with one directory per (run, sync) in each. `staging/<run>-<sync>-<pid>-<id>/` (mode 2770, inside a `staging` that is sticky, 3770) holds `out/`, where the child writes the Parquet it stages (the only place Publisher collects from), and `dlt/`, where dlt keeps its own files, both made by Publisher; the child must create what it writes group-writable (umask 002), so Publisher can remove it. `host/<run>-<sync>-<pid>-<id>/` (mode 0700, owned by Publisher's user) is Publisher's alone: each staged object is moved there before it is read, as a rename (so the two subtrees must be on one filesystem), unless the child's file is owned by another user than Publisher's, when it is copied there byte for byte and the original removed, so that a descriptor the child kept cannot change what Publisher reads. At startup, with `sync.command` set, Publisher creates `staging` (3770) and `host` (0700) if missing, checks both and the work directory itself, and removes what an earlier process left: all of `staging`, which the child writes, and in `host` only a name of the shape a run makes (`<run>-<sync>-<pid>-<id>`), so anything else there is left in place, logged, and stops every sync of the process. A run directory named for a process that is still running (another server on the same directory, which must share this one's PID namespace, since the check is by pid) is left in place, and so is an entry in `staging` that another user owns and Publisher cannot remove, which the supervisor of the child removes. A work directory its group or others can write, a `staging` that is not group-writable and sticky or that others can write, a `host` that is not mode 0700 and owned by Publisher's user, or a subtree that is a symbolic link, is logged with the directory and its mode, and a run then fails while the rest of the server serves. The work directory's parent must not be writable by the child's group. A failed startup check or sweep holds every sync closed until the process restarts. A relative path is resolved against the working directory. A variable and a flag only: never read from the config file (startup refuses a key there), so a push or a write cannot move it.",
   }),
   setting({
      key: "sync.stagingMaxBytes",
      type: integer({ min: 1 }),
      default: 21_474_836_480,
      defaultText: "`21474836480` (20 GiB)",
      fileForbidden: true,
      description:
         "Most bytes a child may stage in one run before it fails the stream staging-full.",
      notes: "Nothing starts a run of a sync yet, and nothing sends or enforces this yet; this is the transport's. It will be sent to the child as `staging.maxBytes`: a child stops before staging past it and fails its stream with the code `staging-full`. It bounds the whole run's staging directory (staged objects and the child's scratch files, in bytes on disk), not one range. dlt normalizes a range beside its extracted files, so leave room for up to one range's normalized files beyond it. Publisher will sum the whole directory, files the child never listed included and a sparse file at its full length, together with the copies it already holds for the run, before it copies each staged object, and stop the child past the bound. A variable and a flag only: never read from the config file (startup refuses a key there), so a push or a write cannot move it.",
   }),
];
