// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/** Whether a set secret is only a name, which a row or a path may hold: a client id, and a username beside a password; some APIs take the key as the username alone. */
export function isNameOnly(
   key: string,
   secrets: Readonly<Record<string, string>>,
): boolean {
   return key === "clientId" || (key === "username" && !!secrets.password);
}
