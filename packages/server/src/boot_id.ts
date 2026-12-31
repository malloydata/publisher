// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { randomUUID } from "node:crypto";

/**
 * One id per process lifetime, drawn once at load. A restart is another boot
 * even when the pid repeats (a container's is always 1), so a host compares
 * it across `/status` reads to tell a restarted worker from a live one. The
 * same value names the process in a run lease's owner.
 */
export const PROCESS_BOOT_ID: string = randomUUID();
