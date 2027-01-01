// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * Test-only: this server's BigQuery client asks with no credential. Preloaded by
 * extract_led_elsewhere.integration.spec.ts, whose `BIGQUERY_EMULATOR_HOST` answers it;
 * nothing here loads in another server.
 */

import { askedWithoutCredential } from "../../../../src/test_helpers/bigquery_over_http";

askedWithoutCredential(process.env.BIGQUERY_EMULATOR_HOST!);
