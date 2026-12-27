// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * Test-only preload (bunfig.toml): turn on the held set of service/locks
 * (docs/design/server-domain.md §2.2), so every spec fails an acquire whose
 * rank is not above every lock its context holds, before it waits. Production
 * never loads this file, so nothing of the check runs there.
 */

import { checkLockOrder } from "../service/locks";

checkLockOrder();
