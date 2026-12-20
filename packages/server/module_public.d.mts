// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

// module_public.mjs, typed for the spec that reads it.

export declare const MODULE_PUBLIC: Record<string, string[] | "open">;
export declare const MODULE_PUBLIC_ALLOWLIST: Record<string, string>;
export declare function isModuleInternal(m: string): boolean;
export declare const MODULE_PUBLIC_RULE: {
   id: string;
   from: (f: string) => boolean;
   to: (
      m: string,
      f: string,
      names?: string[],
      opts?: { ignoreAllowlist?: boolean },
   ) => boolean;
   allowTypeImports: boolean;
   message: string;
};
