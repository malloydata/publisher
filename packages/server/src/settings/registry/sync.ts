// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { setting } from "../setting";
import { string } from "../types";

/** What an environment's syncs may name. */
export const sync = [
   setting({
      key: "sync.sourcesDir",
      type: string(),
      fileForbidden: true,
      description:
         "Directory of the Python source files a sync may run; unset means a sync runs only built-in sources.",
      notes: "The operator-installed directory a sync's `<name>.py:<fn>` source is read from. A sync's `source` is `builtin:<name>` (a source the dlt child ships) or `<name>.py:<fn>` with no path separator; a push or a REST write never names a host path, and with this unset a write that names a file is refused. A relative path is resolved against the working directory. A variable and a flag only: never read from the config file (startup ignores a key there and says so), so a push or a write cannot move it.",
      defaultText: "_unset_",
   }),
];
