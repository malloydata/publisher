// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

// Build a populated store with any release, and read one back over the API.
// Used by build_fixtures.ts (a release writes a fixture store) and
// downgrade.ts (this checkout writes, the previous release opens). What a store holds, on every release:
//
//   config  env/project `cfg`: package `cfgpkg` (a #(materialize) source over a
//           package CSV) and Postgres connection `cfgpg`
//   API     env/project `apienv` created over REST with Postgres connection
//           `apipg`, and package `apipkg` published into it over REST
//   build   one materialization of `cfgpkg`, run to a terminal state

import path from "path";
import {
   brief,
   duckPackage,
   http,
   query,
   startServer,
   writeConfig,
   type Build,
   type Reply,
   type Srv,
} from "./lib";

export interface Layout {
   dir: string;
   root: string;
   config: string;
   prefix: "environments" | "projects";
   cfgPkg: string;
   apiPkg: string;
}

/** The password of every connection here, in a text nothing else in a store holds. */
export const PASSWORD = "store-check-pw-7d1e";

/**
 * A Postgres connection every release accepts (DuckDB connection shapes
 * differ across releases: 0.0.195 takes only attachedDatabases, 0.10.7
 * refuses setupSQL by default). The packages themselves query DuckDB; the
 * connection is there to be kept.
 */
export function pgConnection(name: string) {
   // Port 9 (discard): nothing listens; the connection is a row to keep, and
   // no query here uses it, so no warehouse (and no Docker) is needed.
   return {
      name,
      type: "postgres",
      postgresConnection: {
         host: "127.0.0.1",
         port: 9,
         databaseName: "probe_src",
         userName: "probe",
         password: PASSWORD,
      },
   };
}

export function layout(
   dir: string,
   prefix: "environments" | "projects",
   versioned: boolean,
): Layout {
   const cfgPkg = duckPackage(
      path.join(dir, "cfgpkg"),
      "cfgpkg",
      versioned ? "1.0.0" : null,
      1,
      true,
   );
   const apiPkg = duckPackage(
      path.join(dir, "apipkg"),
      "apipkg",
      versioned ? "1.0.0" : null,
      10,
   );
   const config = writeConfig(
      path.join(dir, "root", "publisher.config.json"),
      [
         {
            name: "cfg",
            packages: [{ name: "cfgpkg", location: cfgPkg }],
            connections: [pgConnection("cfgpg")],
         },
      ],
      prefix,
   );
   return { dir, root: path.join(dir, "root"), config, prefix, cfgPkg, apiPkg };
}

export async function populate(
   l: Layout,
   build: Build,
   label: string,
   env: Record<string, string> = {},
): Promise<Record<string, unknown>> {
   const r: Record<string, unknown> = {};
   const s = await startServer({
      build,
      root: l.root,
      // 0.0.195 has no --config: the file sits in the root it reads.
      config:
         build.kind === "release" && build.version === "0.0.195"
            ? undefined
            : l.config,
      init: true,
      env,
      label,
      logDir: l.dir,
   });
   try {
      r.boot = await s.settle();
      r.createEnv = brief(
         await http(s.base, "POST", `/api/v0/${l.prefix}`, {
            name: "apienv",
            packages: [],
            connections: [pgConnection("apipg")],
         }),
         200,
      );
      r.publish = brief(
         await http(s.base, "POST", `/api/v0/${l.prefix}/apienv/packages`, {
            name: "apipkg",
            location: l.apiPkg,
         }),
         200,
      );
      r.materialize = await materialize(s, l.prefix);
      r.read = await readBack(s, l.prefix);
   } finally {
      await s.stop();
   }
   return r;
}

async function materialize(s: Srv, prefix: string): Promise<unknown> {
   const url = `/api/v0/${prefix}/cfg/packages/cfgpkg/materializations`;
   const created = await http(s.base, "POST", url, {});
   const id = (created.body as { id?: string })?.id;
   if (!id) return { created: brief(created, 400) };
   let rec: Reply = created;
   for (let i = 0; i < 300; i++) {
      rec = await http(s.base, "GET", `${url}/${id}`);
      const st = (rec.body as { status?: string })?.status ?? "";
      // Terminal only: MANIFEST_ROWS_READY is a step on the way to
      // MANIFEST_FILE_READY, and a read taken there races the commit.
      if (/FILE_READY|SUCCE|FAIL|CANCEL|ERROR|COMPLETE/i.test(st)) break;
      await Bun.sleep(200);
   }
   return {
      id,
      status: (rec.body as { status?: string })?.status,
      rec: brief(rec, 300),
   };
}

/** What a server says it holds, in a shape two releases can be compared on. */
export async function readBack(
   s: Srv,
   prefix: string,
): Promise<Record<string, unknown>> {
   const out: Record<string, unknown> = {};
   const envs = await http(s.base, "GET", `/api/v0/${prefix}`);
   out.envs =
      envs.status === 200
         ? (envs.body as { name: string }[]).map((e) => e.name).sort()
         : brief(envs, 300);
   for (const env of ["cfg", "apienv"]) {
      const pk = await http(s.base, "GET", `/api/v0/${prefix}/${env}/packages`);
      const cn = await http(
         s.base,
         "GET",
         `/api/v0/${prefix}/${env}/connections`,
      );
      out[env] = {
         packages:
            pk.status === 200
               ? (pk.body as { name: string; versionId?: string | null }[]).map(
                    (p) => `${p.name}@${p.versionId ?? "unversioned"}`,
                 )
               : brief(pk, 300),
         connections:
            cn.status === 200
               ? (cn.body as { name: string }[]).map((c) => c.name).sort()
               : brief(cn, 300),
      };
   }
   const mz = await http(
      s.base,
      "GET",
      `/api/v0/${prefix}/cfg/packages/cfgpkg/materializations`,
   );
   const runs = (Array.isArray(mz.body)
      ? mz.body
      : ((mz.body as { materializations?: unknown[] } | undefined)
           ?.materializations ?? [])) as unknown as {
      id: string;
      status: string;
      metadata?: Record<string, unknown> | null;
   }[];
   out.materializations =
      mz.status === 200
         ? runs.map((m) => `${m.id.slice(0, 8)}:${m.status}`)
         : brief(mz, 300);
   // 0.32.x answers these from a run's stored metadata, later releases from
   // its columns.
   out.runControlFields = runs.map(({ metadata: m }) => [
      m?.trigger,
      m?.mode,
      m?.scope,
      m?.versionId,
   ]);
   out.queryCfg = brief(
      await query(
         s.base,
         "cfg",
         "cfgpkg",
         "model.malloy",
         "run: numbers -> which",
         prefix,
      ),
      200,
   );
   out.queryCfgPersisted = brief(
      await query(
         s.base,
         "cfg",
         "cfgpkg",
         "model.malloy",
         "run: sums -> { select: * ; order_by: grp }",
         prefix,
      ),
      200,
   );
   out.queryApi = brief(
      await query(
         s.base,
         "apienv",
         "apipkg",
         "model.malloy",
         "run: numbers -> which",
         prefix,
      ),
      200,
   );
   // With `capturedAt`: a release that found none would capture it again.
   const contracts: Record<string, unknown> = {};
   for (const at of ["cfg/packages/cfgpkg", "apienv/packages/apipkg"]) {
      const { status, body } = await http(
         s.base,
         "GET",
         `/api/v0/${prefix}/${at}/versions/1.0.0/contract`,
      );
      const held = (body ?? {}) as Record<string, unknown>;
      contracts[at] = [
         status,
         held.origin,
         held.contractHash,
         held.contractFile,
         held.capturedAt,
      ];
   }
   out.contracts = contracts;
   return out;
}

/** Rows of the tables both schemas share, keyed so two stores compare. */
export function keyRows(d: Record<string, Record<string, unknown>[]> | string) {
   if (typeof d === "string") return d;
   const nameOf = (t: string) => (d[t] ?? []).map((r) => String(r.name)).sort();
   return {
      tables: Object.keys(d).sort(),
      environments: nameOf("environments"),
      projects: nameOf("projects"),
      packages: (d.packages ?? []).map((r) => `${r.name}`).sort(),
      connections: nameOf("connections"),
      materializations: (d.materializations ?? [])
         .map(
            (r) => `${String(r.id).slice(0, 8)}:${r.package_name}:${r.status}`,
         )
         .sort(),
      build_manifests: (d.build_manifests ?? []).length,
      versions: (d.versions ?? [])
         .map((r) => `${r.package_name}@${r.version_id}`)
         .sort(),
   };
}
