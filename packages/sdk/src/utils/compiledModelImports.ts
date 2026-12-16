// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * Whether a compiled-model response says the model imports other files: its
 * `imports`, or, from a server older than that field, the `modelDef` such a
 * server always returned (outside the typed schema, so read by shape). A server
 * that has `imports` sends no `modelDef` to a read that names its parts.
 */
export function compiledModelHasImports(data: unknown): boolean {
   const imports = (data as { imports?: unknown } | undefined)?.imports;
   if (Array.isArray(imports)) return imports.length > 0;
   const modelDef = (data as { modelDef?: unknown } | undefined)?.modelDef;
   if (typeof modelDef !== "string") return false;
   try {
      const def = JSON.parse(modelDef) as { imports?: unknown[] };
      return Array.isArray(def.imports) && def.imports.length > 0;
   } catch {
      return false;
   }
}
