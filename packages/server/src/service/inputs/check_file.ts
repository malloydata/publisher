// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * A declared contract's check file (docs/inputs.md, §4): one
 * `source: chk_<n> is <conn>.table('<handle>')::<T_n>` per declared input
 * (the handle, not an environment binding's target), each `T_n` written by the served copy's type generator
 * (`typeDeclaration`, which emits a `sql native` column quoted). Written on
 * the main thread, which may read materialization's entry, and compiled once
 * by the package-load worker against the live schemas.
 */

import { identifier, stringLiteral } from "../core/malloy_text";
import { typeDeclaration, type ServedColumn } from "../materialization";
import { typeText, type CheckFile, type VersionContract } from "./contract";

/** The check file for `contract`'s declared inputs; undefined when it has none. */
export function checkFileOf(contract: VersionContract): CheckFile | undefined {
   const declared = contract.inputs.filter((i) => i.origin === "declared");
   if (declared.length === 0) return undefined;
   const lines: string[] = ["##! experimental.virtual_source"];
   const sources: CheckFile["sources"] = [];
   declared.forEach((input, n) => {
      const fields = ((input.schema as { fields?: unknown } | undefined)
         ?.fields ?? []) as Parameters<typeof typeText>[0][];
      const columns: ServedColumn[] = fields.flatMap((f): ServedColumn[] => {
         if (typeof f.name !== "string") return [];
         if (f.type === "sql native" && typeof f.rawType === "string") {
            return [{ name: f.name, type: f.rawType, sqlNative: true }];
         }
         const text = typeText(f);
         return text === undefined
            ? []
            : [{ name: f.name, type: "", declaredType: text }];
      });
      lines.push(
         // malloy-text: the served copy's type generator, names through identifier
         ...typeDeclaration({ typeName: `chk_${n}_type`, columns }).split("\n"),
      );
      sources.push({
         line: lines.length,
         connectionName: input.connectionName,
         handle: input.handle,
      });
      lines.push(
         `source: ${identifier(`chk_${n}`)} is ${identifier(input.connectionName)}.table(${stringLiteral(input.handle)})::${identifier(`chk_${n}_type`)}`,
      );
   });
   return { text: `${lines.join("\n")}\n`, sources };
}
