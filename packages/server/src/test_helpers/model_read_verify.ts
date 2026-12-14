// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

// Every spec reads its models with the kept-read check on: a hit computes the
// read again and fails when it differs, so an input a change adds without
// adding it to the key fails a test (model_read_cache.ts).
import { setModelReadVerifyForTesting } from "../service/model_read_cache";

setModelReadVerifyForTesting(true);
