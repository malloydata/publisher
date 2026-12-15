// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import type { McpServer } from "@modelcontextprotocol/server";
import {
   SkillCatalogError,
   skillEntry,
   SKILL_LIMITS,
   SkillsExtension,
   type Skill,
} from "@modelcontextprotocol/server/ext/skills";
import { EnvironmentNotFoundError, PackageNotFoundError } from "../errors";
import type { PackageLookup } from "../service/environment_ports";
import { parseEnvironmentName, parsePackageName } from "../service/identity";
import {
   BUNDLED_CATALOG,
   resolveSkills,
} from "../service/skills/package_skills";
import { SKILL_MD } from "../service/skills/skill_files";
import type { PackageUrlScope } from "./package_scope";

/** Only a package URL selects a package before the client lists its tools. */
export function attachPackageSkills(
   server: McpServer,
   store: PackageLookup,
   scope: PackageUrlScope,
): void {
   const baseUri = `skill://publisher/${encodeURIComponent(scope.environment)}/${encodeURIComponent(scope.package)}/`;

   async function currentSkills() {
      try {
         const environment = await store.getEnvironment(
            parseEnvironmentName(scope.environment),
            false,
         );
         const pkg = await environment.getPackage(
            parsePackageName(scope.package),
            false,
         );
         return resolveSkills(BUNDLED_CATALOG, pkg.defaultSkills()).filter(
            (skill) => skill.origin === "package",
         );
      } catch (error) {
         // Package URLs connect even before a package has loaded successfully.
         if (
            error instanceof EnvironmentNotFoundError ||
            error instanceof PackageNotFoundError
         )
            return [];
         throw error;
      }
   }

   async function publishedSkills() {
      const entries = [];
      for (const skill of await currentSkills()) {
         const files = skill.textResources?.();
         if (!files?.has(SKILL_MD) || files.size > SKILL_LIMITS.files) continue;

         const prefix = `${baseUri}${skill.name}/`;
         const resources = [...files].map(([path, file]) => ({
            uri: prefix + path.split("/").map(encodeURIComponent).join("/"),
            ...file,
         }));
         if (
            resources.reduce((total, file) => total + file.size, 0) >
            SKILL_LIMITS.bytes
         )
            continue;

         // Validate the served SKILL.md once for all extension methods. The
         // package reader may also serve guides that predate Agent Skills.
         const guide = await skill.read(SKILL_MD);
         if (!("text" in guide)) continue;
         let entry: Skill;
         try {
            const manifest = await skillEntry(
               skill.name,
               { [SKILL_MD]: guide.text },
               { baseUri },
            );
            entry = { ...manifest, resources };
         } catch (error) {
            if (error instanceof SkillCatalogError) continue;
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
   }

   new SkillsExtension({
      baseUri,
      cacheHint: { ttlMs: 0, cacheScope: "private" },
      // Look up the currently served package on every request, just like get_skill.
      // Use the existing file readers and their allowlist and change checks.
      source: {
         list: async () => ({
            skills: (await publishedSkills()).map(({ entry }) => entry),
         }),
         get: async (uri) =>
            (await publishedSkills()).find(({ entry }) => entry.uri === uri)
               ?.entry,
         read: async (uri) => {
            // The URI is a lookup key. No caller-controlled path reaches disk.
            for (const { paths, skill } of await publishedSkills()) {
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
         },
      },
   }).attach(server);
}
