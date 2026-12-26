// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * One persist-corpus model planned as a package load plans a model, and each
 * planned source's addressing under a fixed connection identity and digest:
 * the shared core of the materialization corpus goldens and the
 * address-parity spec, which compares today's addresses with the ones the
 * goldens recorded.
 */

import {
   FixedConnectionMap,
   makeDigest,
   type PersistSource,
   Runtime,
   type URLReader,
} from "@malloydata/malloy";
import * as fs from "fs";
import * as path from "path";
import { UnknownConnectionKeys } from "../service/address/stored_identity";
import type { StoredAddressPort } from "../service/materialization/domain/plan_input";
import {
   buildSQLOf,
   compilerBuildId,
} from "../service/materialization/plan/addressing";
import {
   packageFileCandidates,
   type StoredAddressInputs,
   textAddressesOf,
} from "../service/materialization/plan/text_addresses";
import { storedAddressPortOf } from "../service/package/stored_address_port";
import {
   collectModelBuildPlan,
   modelPlanArgs,
   emptyBuildPlanParts,
   finishBuildPlan,
   type CompiledBuildPlan,
   type FinishedBuildPlan,
} from "../service/materialization/plan/build_plan";
import { newCrossFileCompanions } from "../service/materialization/plan/materialize_compile";
import { compileURL } from "../service/core/compile_root";
import { overlayKey } from "../service/core/overlay_key";
import { type CorpusModel, HAMMER_URL } from "./persist_corpus";

/** The digest every golden compiler key is computed with, per connection. */
export function fixedDigest(connectionName: string): string {
   return `golden-digest:${connectionName}`;
}

/** The stored identity every golden address is computed with, per connection. */
function fixedIdentity(connectionName: string): string {
   return `golden-identity:${connectionName}`;
}

/**
 * `port`'s answers for `compiled`'s text addresses, each connection's
 * stored identity the fixed one ({@link fixedIdentity}), so an address is
 * the same on every machine.
 */
export async function fixedAddressInputs(
   compiled: Pick<CompiledBuildPlan, "addressReads" | "tables">,
   port: StoredAddressPort,
): Promise<StoredAddressInputs> {
   const identities: Record<string, string> = {};
   for (const { source } of Object.values(compiled.tables)) {
      identities[source.connectionName] = fixedIdentity(source.connectionName);
   }
   const packageFiles = new Map<
      string,
      Awaited<ReturnType<StoredAddressPort["packageFiles"]>>
   >();
   for (const { connectionName, handle } of packageFileCandidates(
      compiled.addressReads ?? {},
   )) {
      const files = await port.packageFiles(connectionName, handle);
      if (files.length > 0) {
         packageFiles.set(JSON.stringify([connectionName, handle]), files);
      }
   }
   const { connectionIdentity: _i, packageFiles: _f, ...rest } = port;
   return { port: rest, identities, packageFiles };
}

/**
 * Each of `compiled`'s text addresses under the fixed identities
 * ({@link fixedAddressInputs}), by sourceID; a table with none is left out.
 */
export async function fixedTextAddresses(
   compiled: FinishedBuildPlan,
   port: StoredAddressPort,
): Promise<Record<string, string>> {
   const computed = textAddressesOf(
      compiled,
      await fixedAddressInputs(compiled, port),
   );
   return Object.fromEntries(
      Object.entries(computed).flatMap(([id, a]) =>
         typeof a === "string" ? [[id, a]] : [],
      ),
   );
}

/** One planned source's addressing, as the build would compute it. */
export interface SourceAddressing {
   sourceID: string;
   name: string;
   connectionName: string;
   /** The sourceIDs on the tables it reads (the plan's build edges). */
   reads: string[];
   /** Why it cannot be keyed, when it cannot (no address, no SQL). */
   unkeyable?: string;
   /** The real address and compiler key, mapped to the fixed-digest ones. */
   realAddress?: string;
   address?: string;
   realKey?: string;
   key?: string;
   /** The compiler key is not `makeDigest(digest, sql)`: unexpected. */
   keyIsNotSqlDigest?: true;
   addressSQL?: string;
   buildSQL?: string;
   /** The build SQL with every other planned source built (a chained read). */
   chainedBuildSQL?: string;
}

/**
 * Each planned source's addressing, in build order, each source once:
 * `fixed`, each address under the fixed identities
 * ({@link fixedTextAddresses}), absent when the plan's own are.
 */
export function addressesOf(
   compiled: CompiledBuildPlan,
   fixed: Readonly<Record<string, string>> = {},
): SourceAddressing[] {
   const digests = compiled.connectionDigests;
   const fixedDigests: Record<string, string> = {};
   const seen = new Set<string>();
   const ordered: { source: PersistSource; reads: string[] }[] = [];
   for (const build of compiled.builds) {
      for (const sourceID of build.order) {
         const source = compiled.tables[sourceID]?.source;
         if (!source || seen.has(sourceID)) continue;
         seen.add(sourceID);
         fixedDigests[source.connectionName] = fixedDigest(
            source.connectionName,
         );
         ordered.push({ source, reads: build.dependsOn[sourceID] ?? [] });
      }
   }
   // Keys first, so each source's chained build SQL can read the others.
   const keys = new Map<string, string>();
   for (const { source } of ordered) {
      try {
         keys.set(
            source.sourceID,
            compilerBuildId(source, compiled.tables[source.sourceID]?.target),
         );
      } catch {
         // Unkeyable: reported below.
      }
   }
   return ordered.map(({ source, reads }) => {
      const base = {
         sourceID: source.sourceID,
         name: source.name,
         connectionName: source.connectionName,
         reads,
      };
      const target = compiled.tables[source.sourceID]?.target;
      try {
         // Unkeyable: reported below.
         buildSQLOf(source, { entries: {} }, target);
         const planned = compiled.addresses?.[source.sourceID];
         if (typeof planned !== "string") {
            throw new Error(planned?.unaddressable ?? "no planned address");
         }
         const realAddress = planned;
         const address = fixed[source.sourceID] ?? planned;
         const addressSQL = target
            ? target.sql
            : buildSQLOf(source, { entries: {} });
         const realKey = keys.get(source.sourceID);
         const digest = digests[source.connectionName];
         const keyIsSqlDigest =
            realKey !== undefined &&
            digest !== undefined &&
            realKey === makeDigest(digest, addressSQL);
         const buildSQL = buildSQLOf(source, { entries: {} }, target);
         const others: Record<string, { tableName: string }> = {};
         for (const other of ordered) {
            const key = keys.get(other.source.sourceID);
            if (other.source === source || key === undefined) continue;
            others[key] = { tableName: `built.${other.source.name}` };
         }
         const chainedBuildSQL = buildSQLOf(
            source,
            { entries: others },
            target,
         );
         return {
            ...base,
            realAddress,
            address,
            realKey,
            key: keyIsSqlDigest
               ? makeDigest(fixedDigests[source.connectionName], addressSQL)
               : undefined,
            ...(keyIsSqlDigest ? {} : { keyIsNotSqlDigest: true as const }),
            addressSQL,
            buildSQL,
            chainedBuildSQL,
         };
      } catch (error) {
         return {
            ...base,
            unkeyable: error instanceof Error ? error.message : String(error),
         };
      }
   });
}

/** A reader over `files`, with `overlay` (keyed by `overlayKey`) in front. */
function readerOf(
   files: ReadonlyMap<string, string>,
   overlay: ReadonlyMap<string, string> = new Map(),
): URLReader {
   return {
      readURL: async (url: URL) => {
         const text = overlay.get(overlayKey(url)) ?? files.get(url.href);
         if (text === undefined) throw new Error(`not found: ${url.href}`);
         return text;
      },
   };
}

/** Whole-package plans already made, by the corpus files and root. */
const packagePlans = new WeakMap<
   ReadonlyMap<string, string>,
   Map<string, Promise<FinishedBuildPlan>>
>();

/**
 * Plan one corpus model's package as a package load plans it, under `root`:
 * every `.malloy` file of the model's package directory is planned as a
 * model, into one plan, so a source is planned from the file that declares
 * it whichever model imports it. Its files are rehomed from the corpus's
 * `HAMMER_URL` URLs to the ones a package compiles under. `onOverlay` sees every
 * generated file set handed to a compile. The models of one scenario share
 * one plan. Throws when a model does not compile.
 */
export async function planCorpusModel(
   model: CorpusModel,
   root: string,
   onOverlay: (overlay: ReadonlyMap<string, string>) => void = () => {},
   /** Plan the entry model alone, not its whole package. */
   options: { entryOnly?: boolean } = {},
): Promise<FinishedBuildPlan> {
   if (options.entryOnly) {
      return planCorpusPackage(model, root, onOverlay, true);
   }
   let byRoot = packagePlans.get(model.files);
   if (!byRoot) packagePlans.set(model.files, (byRoot = new Map()));
   const relative = model.entry.slice(HAMMER_URL.length).split("/");
   const key = `${root}\u0000${relative[0]}`;
   let plan = byRoot.get(key);
   if (!plan) {
      plan = planCorpusPackage(model, root, onOverlay);
      byRoot.set(key, plan);
   }
   return plan;
}

async function planCorpusPackage(
   model: CorpusModel,
   root: string,
   onOverlay: (overlay: ReadonlyMap<string, string>) => void,
   entryOnly = false,
): Promise<FinishedBuildPlan> {
   const relative = model.entry.slice(HAMMER_URL.length).split("/");
   const packagePath = path.join(root, relative[0]);
   const prefix = `${HAMMER_URL}${relative[0]}/`;
   // The package under the folder every package compiles in, the scenario's
   // others beside it.
   const rehome = (url: string) =>
      compileURL(
         url.startsWith(prefix)
            ? url.slice(prefix.length)
            : `../${url.slice(HAMMER_URL.length)}`,
      ).href;
   const files = new Map(
      [...model.files].map(([url, text]) => [rehome(url), text] as const),
   );
   const modelPaths = [...model.files.keys()]
      .filter((url) => url.startsWith(prefix) && url.endsWith(".malloy"))
      .map((url) => url.slice(prefix.length))
      // As a package lists its models (listPackageTree): a file under a
      // dot-directory is no model, and is planned only through its importer.
      .filter((p) => !p.split("/").some((segment) => segment.startsWith(".")))
      .filter((p) => !entryOnly || `${prefix}${p}` === model.entry)
      .sort();
   const connections = new FixedConnectionMap(
      new Map([...model.connections]),
      [...model.connections.keys()][0],
   );
   const runtimeOver = (overlay?: ReadonlyMap<string, string>) =>
      new Runtime({ urlReader: readerOf(files, overlay), connections });
   const parts = emptyBuildPlanParts();
   // One compile of each cross-file parent's file for the whole plan, as a
   // package's plan shares it.
   const crossFileCompanions = newCrossFileCompanions();
   for (const modelPath of modelPaths) {
      const entry = new URL(rehome(`${prefix}${modelPath}`));
      const runtime = runtimeOver();
      const materializer = runtime.loadModel(entry);
      const malloyModel = await materializer.getModel();
      await collectModelBuildPlan(
         parts,
         modelPlanArgs(
            {
               modelPath,
               packagePath,
               materializer,
               malloyModel,
               runtime,
               getRuntime: async (overlay) => {
                  onOverlay(overlay);
                  return {
                     runtime: runtimeOver(overlay),
                     importBaseURL: new URL(".", entry),
                  };
               },
            },
            {},
            { crossFileCompanions },
         ),
      );
   }
   const connectionDigests: Record<string, string> = {};
   for (const [name, c] of model.connections) {
      connectionDigests[name] = await c.getDigest();
   }
   // Each definition's text as the package's files hold it, each
   // connection's identity the fixed one.
   fs.mkdirSync(packagePath, { recursive: true });
   const port = await storedAddressPortOf({
      packagePath,
      environmentName: "corpus",
      packageName: relative[0],
      versionId: undefined,
      unknownKeys: new UnknownConnectionKeys(() => {}),
      overlay: new Map(
         [...model.files]
            .filter(([url]) => url.startsWith(prefix))
            .map(([url, text]) => [url.slice(prefix.length), text]),
      ),
   });
   // As a package's plan is: each `name=` its own table, before anything
   // reads an address, and every author collision refused.
   return finishBuildPlan(parts, {
      connectionDigests,
      connections: new Map([...model.connections]),
      versionScoped: false,
      keepIncrementalUnbuildable: true,
      storedAddress: await fixedAddressInputs(parts, port),
   });
}
