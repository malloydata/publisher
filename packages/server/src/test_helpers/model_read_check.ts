// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

// Preloaded for every spec (bunfig.toml): each model read answered from kept
// text builds the text again and throws when the two differ. A change that
// makes the read depend on something its cache key leaves out then fails any
// spec that reads one model twice (model_read_cache.ts).
import { modelReadCache } from "../service/model_read_cache";

modelReadCache.setVerifyForTesting(true);
