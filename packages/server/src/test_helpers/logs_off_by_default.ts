// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * Test-only preload (bunfig.toml): the logs store is off unless a spec turns
 * it on. With it on, every EnvironmentStore a spec builds also sets up the
 * built-in `logs` environment, and every server a spec starts writes a store,
 * which changes environment counts and status bodies that specs about other
 * things assert. The settings read the process's variables, and a server a
 * spec spawns inherits them, so one default here covers both. A spec about
 * the logs store sets `PUBLISHER_LOGS_ENABLED=true` itself.
 */
process.env.PUBLISHER_LOGS_ENABLED ??= "false";
