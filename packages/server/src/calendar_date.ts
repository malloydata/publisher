// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/** Whether `text` is a real day written YYYY-MM-DD (not `2026-02-30`). */
export function isCalendarDate(text: string): boolean {
   if (!/^\d{4}-\d{2}-\d{2}$/.test(text)) return false;
   const date = new Date(`${text}T00:00:00Z`);
   return !Number.isNaN(date.getTime()) && date.toISOString().startsWith(text);
}
