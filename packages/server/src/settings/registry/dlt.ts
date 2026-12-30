// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import path from "path";
import { setting } from "../setting";
import { integer, list, string } from "../types";

/** The dlt child that pulls from a source: a command Publisher starts. */
export const dlt = [
   setting({
      key: "dlt.command",
      type: list({ ordered: true }),
      fileForbidden: true,
      description:
         "The argv of the dlt child, started per pull with no shell; unset means nothing can be pulled.",
      notes: "Nothing starts a dlt run yet. The command Publisher will start as the dlt child: the program, then its arguments, as a list with no shell. Elements are trimmed and a blank one is dropped. A variable splits the list on commas, and so does a flag's value (repeat the flag for each element), so an element cannot contain a comma. Write every path in it as an absolute one: the child starts in its run's own `staging/<run>-0-<pid>-<id>/dlt`, so a relative path is looked up there (a program named with no slash is found through `PATH`). The child runs as Publisher's user and is not a sandbox. Refused on Windows. What passes between the two is in [dlt-child-protocol.yaml](dlt-child-protocol.yaml). A variable and a flag only: never read from the config file (startup refuses a key there), so a push or a write cannot move it.",
      defaultText: "_unset_",
   }),
   setting({
      key: "dlt.workDir",
      type: string(),
      default: (resolving) =>
         path.join(
            path.resolve(process.cwd(), resolving.get("root") as string),
            "publisher_data",
            ".dlt",
         ),
      defaultText: "`<server root>/publisher_data/.dlt`",
      fileForbidden: true,
      description:
         "Directory holding, per dlt run, the Parquet the child stages and the host's own copies of it.",
      notes: "Nothing starts a dlt run yet, so `staging` and `host` stay empty. Where a dlt run keeps its files, in two subtrees with one directory per run in each. `staging/<run>-0-<pid>-<id>/` (mode 2770, inside a `staging` that is sticky, 3770) holds `out/`, where the child writes the Parquet it stages (the only place Publisher collects from), and `dlt/`, where dlt keeps its own files, both made by Publisher; the child must create what it writes group-writable (umask 002), so Publisher can remove it. `host/<run>-0-<pid>-<id>/` (mode 0700, owned by Publisher's user) is Publisher's alone: each staged object is moved there before it is read, as a rename (so the two subtrees must be on one filesystem), unless the child's file is owned by another user than Publisher's, when it is copied there byte for byte and the original removed, so that a descriptor the child kept cannot change what Publisher reads. At startup, once the server holds its store (so one that waits to take over leaves the running one's files alone), Publisher creates `staging` (3770) and `host` (0700) if missing, checks both and the work directory itself, and removes what an earlier process left: all of `staging`, which the child writes, and in `host` only a name of the shape a run makes (`<run>-0-<pid>-<id>`), so anything else there is left in place and logged. With `dlt.command` unset it makes no work directory, but still clears one that is there. A run directory named for a process that is still running (another server on the same directory, which must share this one's PID namespace, since the check is by pid) is left in place, and so is an entry in `staging` that another user owns and Publisher cannot remove. A work directory its group or others can write, a `staging` that is not group-writable and sticky or that others can write, a `host` that is not mode 0700 and owned by Publisher's user, or a subtree that is a symbolic link, is logged with the directory and its mode, and a run then fails while the rest of the server serves. The work directory's parent must not be writable by the child's group. Until the startup check and sweep have succeeded every dlt run is refused: each run tries a failed one again before it starts a child. A relative path is resolved against the working directory. A variable and a flag only: never read from the config file (startup refuses a key there), so a push or a write cannot move it.",
   }),
   setting({
      key: "dlt.stagingMaxBytes",
      type: integer({ min: 1 }),
      default: 21_474_836_480,
      defaultText: "`21474836480` (20 GiB)",
      fileForbidden: true,
      description:
         "Most bytes a child may stage for one table of a run before it fails the stream staging-full.",
      notes: "Nothing starts a dlt run yet. Publisher will send it to the child as `staging.maxBytes`: a child stops before staging past it and fails its stream with the code `staging-full`. It bounds the staging directory of one table a run pulls (staged objects and the child's scratch files, in bytes on disk), not one range. dlt normalizes a range beside its extracted files, so leave room for up to one range's normalized files beyond it. Publisher sums the whole directory, files the child never listed included and a sparse file at its full length, together with what it already holds for that table, before it takes a range's files, and stops the child past the bound. A variable and a flag only: never read from the config file (startup refuses a key there), so a push or a write cannot move it.",
   }),
];
