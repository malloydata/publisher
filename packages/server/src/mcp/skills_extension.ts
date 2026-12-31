// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import {
   McpServer,
   ProtocolError,
   ProtocolErrorCode,
} from "@modelcontextprotocol/server";
import {
   SkillCatalogError,
   skillEntry,
   SKILL_LIMITS,
   SkillsExtension,
   type Skill,
} from "@modelcontextprotocol/server/ext/skills";
import { EnvironmentNotFoundError, PackageNotFoundError } from "../errors";
import { logger } from "../logger";
import type { PackageLookup } from "../service/server_root/environment_ports";
import {
   parseEnvironmentName,
   parsePackageName,
} from "../service/core/identity";
import {
   BUNDLED_CATALOG,
   resolveSkills,
   type DefaultSkills,
} from "../service/skills/package_skills";
import { SKILL_MD } from "../service/skills/skill_files";
import { classifyToolError } from "./handler_utils";
import type { PackageUrlScope } from "./package_scope";
import { packageToAnswer } from "../service/package/load_package";

type SkillsExtensionOperation = "skills/list" | "skills/get" | "resources/read";

const warnedSkippedSkills = new WeakMap<DefaultSkills, Set<string>>();

function warnSkippedSkill(
   defaults: DefaultSkills,
   scope: PackageUrlScope,
   skill: string,
   reason: string,
): void {
   let warned = warnedSkippedSkills.get(defaults);
   if (!warned) {
      warned = new Set();
      warnedSkippedSkills.set(defaults, warned);
   }
   if (warned.has(skill)) return;
   warned.add(skill);
   logger.warn("Package skill omitted from MCP Skills extension", {
      environment: scope.environment,
      package: scope.package,
      skill,
      reason,
   });
}

/** Only a package URL selects a package before the client lists its tools. */
export function attachPackageSkills(
   server: McpServer,
   store: PackageLookup,
   scope: PackageUrlScope,
): void {
   const baseUri = `skill://publisher/${encodeURIComponent(scope.environment)}/${encodeURIComponent(scope.package)}/`;

   function failExtension(
      operation: SkillsExtensionOperation,
      error: unknown,
   ): never {
      if (error instanceof ProtocolError) throw error;
      // The answer get_skill gives for this lookup: mapped, redacted and logged.
      const { message } = classifyToolError(
         operation,
         `${scope.environment}/${scope.package}`,
         error,
      );
      throw new ProtocolError(ProtocolErrorCode.InternalError, message);
   }

   async function currentSkills(operation: SkillsExtensionOperation) {
      try {
         const environment = await store.getEnvironment(
            parseEnvironmentName(scope.environment),
            false,
         );
         const pkg = await packageToAnswer(
            environment,
            parsePackageName(scope.package),
         );
         const defaults = pkg.defaultSkills();
         return {
            defaults,
            skills: resolveSkills(BUNDLED_CATALOG, defaults).filter(
               (skill) => skill.origin === "package",
            ),
         };
      } catch (error) {
         // Package URLs connect even before a package has loaded successfully.
         if (
            error instanceof EnvironmentNotFoundError ||
            error instanceof PackageNotFoundError
         )
            return undefined;
         return failExtension(operation, error);
      }
   }

   async function publishedSkills(operation: SkillsExtensionOperation) {
      const current = await currentSkills(operation);
      if (!current) return [];
      const { defaults, skills } = current;
      const entries = [];
      try {
         for (const skill of skills) {
            const files = skill.textResources?.();
            if (!files?.has(SKILL_MD)) {
               warnSkippedSkill(
                  defaults,
                  scope,
                  skill.name,
                  "missing SKILL.md",
               );
               continue;
            }
            if (files.size > SKILL_LIMITS.files) {
               warnSkippedSkill(
                  defaults,
                  scope,
                  skill.name,
                  `exceeds file limit (${files.size} > ${SKILL_LIMITS.files})`,
               );
               continue;
            }

            const prefix = `${baseUri}${skill.name}/`;
            const resources = [...files].map(([path, file]) => ({
               uri: prefix + path.split("/").map(encodeURIComponent).join("/"),
               ...file,
            }));
            const totalBytes = resources.reduce(
               (total, file) => total + file.size,
               0,
            );
            if (totalBytes > SKILL_LIMITS.bytes) {
               warnSkippedSkill(
                  defaults,
                  scope,
                  skill.name,
                  `exceeds size limit (${totalBytes} > ${SKILL_LIMITS.bytes} bytes)`,
               );
               continue;
            }

            // Validate the served SKILL.md once for all extension methods. The
            // package reader may also serve guides that predate Agent Skills.
            const guide = await skill.read(SKILL_MD);
            if (!("text" in guide)) {
               warnSkippedSkill(
                  defaults,
                  scope,
                  skill.name,
                  "SKILL.md is not readable as text",
               );
               continue;
            }
            let entry: Skill;
            try {
               const manifest = await skillEntry(
                  skill.name,
                  { [SKILL_MD]: guide.text },
                  { baseUri },
               );
               entry = { ...manifest, resources };
            } catch (error) {
               if (error instanceof SkillCatalogError) {
                  warnSkippedSkill(defaults, scope, skill.name, error.message);
                  continue;
               }
               throw error;
            }

            const paths = new Map(
               [...files.keys()].map((path, index) => [
                  resources[index]!.uri,
                  path,
               ]),
            );
            entries.push({ entry, paths, skill });
         }
         return entries;
      } catch (error) {
         return failExtension(operation, error);
      }
   }

   new SkillsExtension({
      baseUri,
      cacheHint: { ttlMs: 0, cacheScope: "private" },
      // Look up the currently served package on every request, just like get_skill.
      // Use the existing file readers and their allowlist and change checks.
      source: {
         list: async () => ({
            skills: (await publishedSkills("skills/list")).map(
               ({ entry }) => entry,
            ),
         }),
         get: async (uri) =>
            (await publishedSkills("skills/get")).find(
               ({ entry }) => entry.uri === uri,
            )?.entry,
         read: async (uri) => {
            try {
               // The URI is a lookup key. No caller-controlled path reaches disk.
               for (const { paths, skill } of await publishedSkills(
                  "resources/read",
               )) {
                  const path = paths.get(uri);
                  if (path === undefined) continue;
                  const read = await skill.read(path);
                  if ("text" in read) {
                     return {
                        ...read,
                        mimeType: path.toLowerCase().endsWith(".md")
                           ? "text/markdown"
                           : "text/plain",
                     };
                  }
                  return undefined;
               }
               return undefined;
            } catch (error) {
               return failExtension("resources/read", error);
            }
         },
      },
   }).attach(server);
}
