// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * Whether this run is the nightly suite. A spec that boots a full server to
 * pin a long-term golden runs there, not on every pull request:
 * `describe.skipIf(!NIGHTLY)(…)`. Set `PUBLISHER_TEST_NIGHTLY=true` to run one
 * by hand.
 *
 * The nightly workflow does not set it yet: the nightly suite's hooks are in
 * a pull request of their own (#2908), and a step that runs these specs with
 * the variable set goes there.
 */
export const NIGHTLY = process.env.PUBLISHER_TEST_NIGHTLY === "true";
