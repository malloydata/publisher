// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

// Thin REST client for the running Publisher server. One instance is bound to a
// (baseUrl, environment) pair. Everything the scenarios need: package inspection,
// materialization create/poll, manifest binding, and querying with both the
// compiled-SQL (routing evidence) and the row values (correctness).

export type MaterializationStatus =
   | "PENDING"
   | "COMPILING"
   | "BUILDING"
   | "MANIFEST_FILE_READY"
   | "FAILED"
   | "CANCELLED"
   | string;

const TERMINAL = new Set(["MANIFEST_FILE_READY", "FAILED", "CANCELLED"]);

export interface QueryOutcome {
   /** The SQL the served query compiled to — routing evidence. */
   sql: string;
   /** Row values (from the compact result form). */
   rows: Record<string, unknown>[];
   /** Raw full-result JSON string, for anything else a scenario wants. */
   raw: string;
   /**
    * Which tier produced this answer: `storage`, `live_fallback`, or absent
    * when the query never reached the routing decision.
    *
    * The only direct evidence a scenario has that a materialized table was
    * READ. Every other signal is circumstantial — a binding proves one exists,
    * and the rows prove nothing at all, because a correct tier and a live
    * fallback return the same answer by design. That is the whole feature, and
    * it is also why a scenario asserting rows alone cannot tell them apart.
    */
   servedFrom?: string;
}

export class Rest {
   constructor(
      readonly baseUrl: string,
      readonly env: string,
   ) {}

   private pkgUrl(pkg: string, suffix = ""): string {
      return `${this.baseUrl}/api/v0/environments/${this.env}/packages/${pkg}${suffix}`;
   }

   private destinationUrl(dest: string, suffix = ""): string {
      return `${this.baseUrl}/api/v0/environments/${this.env}/storageDestinations/${dest}${suffix}`;
   }

   /** `GET …/storageDestinations/{dest}/schemas/{schema}/tables` — table names. */
   async listDestinationTables(
      dest: string,
      schema: string,
   ): Promise<string[]> {
      const res = await fetch(
         this.destinationUrl(dest, `/schemas/${schema}/tables`),
      );
      if (!res.ok)
         throw new Error(
            `listDestinationTables ${dest}.${schema} ${res.status}: ${await res.text()}`,
         );
      const rows = (await res.json()) as { name: string }[];
      return rows.map((r) => r.name);
   }

   /** The listing's HTTP status alone, for a listing expected to be refused. */
   async listDestinationTablesStatus(
      dest: string,
      schema: string,
   ): Promise<{ status: number; body: string }> {
      const res = await fetch(
         this.destinationUrl(dest, `/schemas/${schema}/tables`),
      );
      return { status: res.status, body: await res.text() };
   }

   /** `DELETE …/storageDestinations/{dest}/schemas/{schema}/tables/{table}`. */
   async dropDestinationTable(
      dest: string,
      schema: string,
      table: string,
   ): Promise<number> {
      const res = await fetch(
         this.destinationUrl(dest, `/schemas/${schema}/tables/${table}`),
         { method: "DELETE" },
      );
      if (!res.ok)
         throw new Error(
            `dropDestinationTable ${dest}.${schema}.${table} ${res.status}: ${await res.text()}`,
         );
      return res.status;
   }

   /** `POST …/storageDestinations/{dest}/fileCleanups` — what it reclaimed. */
   async createFileCleanup(
      dest: string,
      body: { snapshotsOlderThan: string; filesOlderThan: string },
   ): Promise<{ expiredSnapshots: number; deletedFiles: number }> {
      const res = await fetch(this.destinationUrl(dest, "/fileCleanups"), {
         method: "POST",
         headers: { "Content-Type": "application/json" },
         body: JSON.stringify(body),
      });
      if (res.status !== 201)
         throw new Error(
            `createFileCleanup ${dest} ${res.status}: ${await res.text()}`,
         );
      return (await res.json()) as {
         expiredSnapshots: number;
         deletedFiles: number;
      };
   }

   async status(): Promise<{
      operationalState?: string;
      loadErrors?: unknown;
   }> {
      const res = await fetch(`${this.baseUrl}/api/v0/status`);
      return (await res.json()) as {
         operationalState?: string;
         loadErrors?: unknown;
      };
   }

   /**
    * (Re-)publish a package through the author-in-the-loop gate
    * (POST /environments/:env/packages with `{ name }`, no location — registering
    * the already-on-disk directory). Unlike startup/reload (fail-safe, warn-only),
    * this path is strict, so it 4xx's on e.g. a persist-target collision.
    * Returns the outcome rather than throwing so a
    * scenario can assert either an accept or a refusal.
    */
   async addPackage(
      pkg: string,
   ): Promise<{ ok: true } | { ok: false; status: number; error: string }> {
      const res = await fetch(
         `${this.baseUrl}/api/v0/environments/${this.env}/packages`,
         {
            method: "POST",
            headers: { "content-type": "application/json" },
            body: JSON.stringify({ name: pkg }),
         },
      );
      if (res.ok) return { ok: true };
      return { ok: false, status: res.status, error: await res.text() };
   }

   /**
    * Publish a package from a directory on this host (POST /packages with a
    * `location`): a versioned publish, of the version in the directory's
    * publisher.json. Returns the
    * outcome and the body either way, so a scenario can assert a publish or a
    * refusal and its `reason`.
    */
   async publishFrom(
      pkg: string,
      location: string,
   ): Promise<{ ok: boolean; status: number; body: Record<string, unknown> }> {
      const res = await fetch(
         `${this.baseUrl}/api/v0/environments/${this.env}/packages`,
         {
            method: "POST",
            headers: { "content-type": "application/json" },
            body: JSON.stringify({ name: pkg, location }),
         },
      );
      return {
         ok: res.ok,
         status: res.status,
         body: (await res.json()) as Record<string, unknown>,
      };
   }

   /**
    * POST …/packages?dryRun=true with a `location`: what a publish of that tree
    * would answer (the build plan and the serve verdicts it predicts), with
    * nothing installed.
    */
   async dryRunFrom(
      pkg: string,
      location: string,
   ): Promise<{ ok: boolean; status: number; body: Record<string, unknown> }> {
      const res = await fetch(
         `${this.baseUrl}/api/v0/environments/${this.env}/packages?dryRun=true`,
         {
            method: "POST",
            headers: { "content-type": "application/json" },
            body: JSON.stringify({ name: pkg, location }),
         },
      );
      return {
         ok: res.ok,
         status: res.status,
         body: (await res.json()) as Record<string, unknown>,
      };
   }

   /** PUT …/latest: point the package's latest at a version. */
   async setLatestVersion(
      pkg: string,
      version: string,
   ): Promise<{ ok: boolean; status: number; body: Record<string, unknown> }> {
      const res = await fetch(this.pkgUrl(pkg, "/latest"), {
         method: "PUT",
         headers: { "content-type": "application/json" },
         body: JSON.stringify({ version }),
      });
      return {
         ok: res.ok,
         status: res.status,
         body: (await res.json()) as Record<string, unknown>,
      };
   }

   /** PATCH …/versions/{v}: archive or unarchive one version. */
   async setArchiveStatus(
      pkg: string,
      versionId: string,
      archiveStatus: "archive" | "unarchive",
   ): Promise<{ ok: boolean; status: number; body: Record<string, unknown> }> {
      const res = await fetch(
         this.pkgUrl(pkg, `/versions/${encodeURIComponent(versionId)}`),
         {
            method: "PATCH",
            headers: { "content-type": "application/json" },
            body: JSON.stringify({ archiveStatus }),
         },
      );
      return {
         ok: res.ok,
         status: res.status,
         body: (await res.json()) as Record<string, unknown>,
      };
   }

   /** GET …/versions: the package's published versions, highest first. */
   async listVersions(
      pkg: string,
   ): Promise<{ id: string; latest: boolean; archiveStatus: string }[]> {
      const res = await fetch(this.pkgUrl(pkg, "/versions"));
      if (!res.ok)
         throw new Error(
            `listVersions ${pkg} ${res.status}: ${await res.text()}`,
         );
      return (await res.json()) as {
         id: string;
         latest: boolean;
         archiveStatus: string;
      }[];
   }

   /**
    * This package's entries in /status: every version the server holds, each
    * with whether it is loaded (`loaded: false` for one held but not in
    * memory; absent on an unversioned package's entry) and, for a copy in
    * memory, its `manifestBindingStatus`.
    */
   async statusEntries(pkg: string): Promise<
      {
         versionId?: string | null;
         loaded?: boolean;
         manifestBindingStatus?: string;
      }[]
   > {
      const res = await fetch(`${this.baseUrl}/api/v0/status`);
      const status = (await res.json()) as {
         environments?: {
            name: string;
            packages?: {
               name?: string;
               versionId?: string | null;
               loaded?: boolean;
               manifestBindingStatus?: string;
            }[];
         }[];
      };
      return (
         status.environments
            ?.find((e) => e.name === this.env)
            ?.packages?.filter((p) => p.name === pkg) ?? []
      );
   }

   async listConnections(): Promise<{ name: string }[]> {
      const res = await fetch(
         `${this.baseUrl}/api/v0/environments/${this.env}/connections`,
      );
      if (!res.ok)
         throw new Error(`listConnections ${res.status}: ${await res.text()}`);
      return (await res.json()) as { name: string }[];
   }

   async getPackage(
      pkg: string,
      opts: { reload?: boolean; versionId?: string } = {},
   ): Promise<Record<string, unknown>> {
      const params = new URLSearchParams();
      if (opts.reload) params.set("reload", "true");
      if (opts.versionId) params.set("versionId", opts.versionId);
      const qs = params.toString();
      const res = await fetch(this.pkgUrl(pkg, qs ? `?${qs}` : ""));
      if (!res.ok)
         throw new Error(
            `getPackage ${pkg} ${res.status}: ${await res.text()}`,
         );
      return (await res.json()) as Record<string, unknown>;
   }

   /**
    * Compile-check a model on demand (POST /compile). `source` is appended to the
    * target model for namespace context (pass "" to compile the model as-is).
    * Returns structured diagnostics WITHOUT loading the package into the serving
    * set — the deterministic way to assert a model does/doesn't compile.
    */
   async compile(
      pkg: string,
      modelPath: string,
      source: string,
   ): Promise<{
      status: string;
      problems: { severity?: string; message?: string }[];
   }> {
      const res = await fetch(
         this.pkgUrl(pkg, `/models/${modelPath}/compile`),
         {
            method: "POST",
            headers: { "content-type": "application/json" },
            body: JSON.stringify({ source }),
         },
      );
      const body = (await res.json()) as {
         status?: string;
         problems?: { severity?: string; message?: string }[];
         code?: number;
         message?: string;
      };
      // A compile FAILURE surfaces two ways: 200 with {status:"error", problems}
      // when Malloy returns diagnostics, OR 424 (ModelCompilationError) with a
      // {message} when the compile throws. Normalize both to a compile-error
      // result; only a genuinely unexpected status is a harness error.
      if (res.ok) {
         return {
            status: body.status ?? "success",
            problems: body.problems ?? [],
         };
      }
      if (res.status === 424) {
         return {
            status: "error",
            problems: [{ message: body.message ?? "" }],
         };
      }
      throw new Error(
         `compile ${pkg}/${modelPath} ${res.status}: ${JSON.stringify(body)}`,
      );
   }

   /** Map sourceName -> sourceEntityId from the package build plan. */
   async sourceEntityIds(pkg: string): Promise<Record<string, string>> {
      const p = (await this.getPackage(pkg)) as {
         buildPlan?: { sources?: Record<string, { sourceEntityId?: string }> };
      };
      const out: Record<string, string> = {};
      // Keys are sourceIDs ("sourceName@modelURL"); index by the bare source name.
      for (const [sourceID, s] of Object.entries(p.buildPlan?.sources ?? {})) {
         if (s.sourceEntityId) out[sourceID.split("@")[0]] = s.sourceEntityId;
      }
      return out;
   }

   /** Unload + delete a package from the serving set (DELETE /packages/:pkg). */
   async deletePackage(pkg: string): Promise<void> {
      const res = await fetch(this.pkgUrl(pkg), { method: "DELETE" });
      if (!res.ok)
         throw new Error(
            `deletePackage ${pkg} ${res.status}: ${await res.text()}`,
         );
   }

   /**
    * PATCH a package and return the outcome rather than throwing, so a step
    * can assert a refusal (status and the error's `reason`).
    */
   async tryPatchPackage(
      pkg: string,
      body: Record<string, unknown>,
   ): Promise<{ status: number; body: Record<string, unknown> }> {
      const res = await fetch(this.pkgUrl(pkg), {
         method: "PATCH",
         headers: { "content-type": "application/json" },
         body: JSON.stringify({ name: pkg, ...body }),
      });
      const text = await res.text();
      let json: Record<string, unknown>;
      try {
         json = JSON.parse(text) as Record<string, unknown>;
      } catch {
         json = { text };
      }
      return { status: res.status, body: json };
   }

   async patchPackage(
      pkg: string,
      body: Record<string, unknown>,
   ): Promise<Record<string, unknown>> {
      const res = await fetch(this.pkgUrl(pkg), {
         method: "PATCH",
         headers: { "content-type": "application/json" },
         body: JSON.stringify({ name: pkg, ...body }),
      });
      const json = (await res.json()) as Record<string, unknown>;
      if (!res.ok)
         throw new Error(
            `patchPackage ${pkg} ${res.status}: ${JSON.stringify(json)}`,
         );
      return json;
   }

   /**
    * Clear a package's manifest binding so it serves live. A package with
    * published versions clears through its latest version's manifest route
    * (`PUT …/versions/{version}/manifest` with null): its PATCH reads a null
    * `manifestLocation` as unset, since a generated client sends a field it
    * was never given as null. An unversioned package clears with the PATCH.
    */
   async clearManifest(pkg: string): Promise<Record<string, unknown>> {
      const current = await this.getPackage(pkg);
      const versionId = current.versionId;
      if (typeof versionId !== "string" || versionId === "") {
         return this.patchPackage(pkg, { manifestLocation: null });
      }
      const res = await fetch(
         this.pkgUrl(
            pkg,
            `/versions/${encodeURIComponent(versionId)}/manifest`,
         ),
         {
            method: "PUT",
            headers: { "content-type": "application/json" },
            body: JSON.stringify({ manifestLocation: null }),
         },
      );
      const json = (await res.json()) as Record<string, unknown>;
      if (!res.ok)
         throw new Error(
            `clearManifest ${pkg}@${versionId} ${res.status}: ${JSON.stringify(json)}`,
         );
      return json;
   }

   /**
    * The `entries` map of the package's most recent successful materialization
    * (MANIFEST_FILE_READY). This is the manifest the orchestrator would stamp
    * and distribute; the harness re-serves it via `writeManifest` + a
    * `manifestLocation` PATCH to exercise the orchestrator bind path.
    */
   async latestManifestEntries(pkg: string): Promise<Record<string, unknown>> {
      const runs = await this.listMaterializations(pkg);
      const latest = runs.find(
         (m) =>
            (m.status as string) === "MANIFEST_FILE_READY" &&
            (m.manifest as { entries?: unknown } | undefined)?.entries,
      );
      const entries = (
         latest?.manifest as { entries?: Record<string, unknown> } | undefined
      )?.entries;
      return entries ?? {};
   }

   /** Kick off a materialization. Empty body = auto-run; pass buildInstructions for orchestrated. */
   async createMaterialization(
      pkg: string,
      body: Record<string, unknown> = {},
   ): Promise<{ id: string; status: MaterializationStatus }> {
      const res = await fetch(this.pkgUrl(pkg, "/materializations"), {
         method: "POST",
         headers: { "content-type": "application/json" },
         body: JSON.stringify(body),
      });
      const json = (await res.json()) as {
         id: string;
         status: MaterializationStatus;
      };
      if (!res.ok)
         throw new Error(
            `createMaterialization ${pkg} ${res.status}: ${JSON.stringify(json)}`,
         );
      return json;
   }

   async getMaterialization(
      pkg: string,
      id: string,
   ): Promise<Record<string, unknown>> {
      const res = await fetch(this.pkgUrl(pkg, `/materializations/${id}`));
      if (!res.ok)
         throw new Error(
            `getMaterialization ${res.status}: ${await res.text()}`,
         );
      return (await res.json()) as Record<string, unknown>;
   }

   async pollMaterialization(
      pkg: string,
      id: string,
      timeoutMs = 120_000,
   ): Promise<Record<string, unknown>> {
      const deadline = Date.now() + timeoutMs;
      while (Date.now() < deadline) {
         const rec = await this.getMaterialization(pkg, id);
         if (TERMINAL.has(rec.status as string)) return rec;
         await new Promise((r) => setTimeout(r, 300));
      }
      throw new Error(`materialization ${id} did not reach a terminal state`);
   }

   /** Build + wait; throws with the failure reason unless it reached MANIFEST_FILE_READY. */
   async build(
      pkg: string,
      body: Record<string, unknown> = {},
   ): Promise<Record<string, unknown>> {
      const { id } = await this.createMaterialization(pkg, body);
      const rec = await this.pollMaterialization(pkg, id);
      if (rec.status !== "MANIFEST_FILE_READY") {
         throw new Error(
            `build ${pkg} ended ${rec.status}: ${rec.error ?? rec.message ?? "(no reason)"}`,
         );
      }
      return rec;
   }

   /** Delete a materialization record (record-only: it drops no table). */
   async deleteMaterialization(pkg: string, id: string): Promise<void> {
      const res = await fetch(this.pkgUrl(pkg, `/materializations/${id}`), {
         method: "DELETE",
      });
      if (!res.ok)
         throw new Error(
            `deleteMaterialization ${pkg}/${id} ${res.status}: ${await res.text()}`,
         );
   }

   /**
    * Delete the most recent successful materialization's record. Record-only:
    * its tables stay. Returns the id deleted (throws if there is none).
    */
   async forgetLatest(pkg: string): Promise<string> {
      const mats = await this.listMaterializations(pkg);
      const ready = mats
         .filter((m) => m.status === "MANIFEST_FILE_READY")
         .sort((a, b) => String(b.id).localeCompare(String(a.id)));
      const id = ready[0]?.id as string | undefined;
      if (!id)
         throw new Error(`forgetLatest ${pkg}: no successful materialization`);
      await this.deleteMaterialization(pkg, id);
      return id;
   }

   async listMaterializations(pkg: string): Promise<Record<string, unknown>[]> {
      const res = await fetch(this.pkgUrl(pkg, "/materializations"));
      if (!res.ok) throw new Error(`listMaterializations ${res.status}`);
      const json = (await res.json()) as unknown;
      return (
         Array.isArray(json)
            ? json
            : ((json as { materializations?: [] }).materializations ?? [])
      ) as Record<string, unknown>[];
   }

   /** Run a raw SQL statement against a registered connection (e.g. operator DDL). */
   async connectionSql(conn: string, sqlStatement: string): Promise<unknown> {
      const res = await fetch(
         `${this.baseUrl}/api/v0/environments/${this.env}/connections/${conn}/sqlQuery`,
         {
            method: "POST",
            headers: { "content-type": "application/json" },
            body: JSON.stringify({ sqlStatement }),
         },
      );
      const json = (await res.json()) as unknown;
      if (!res.ok)
         throw new Error(
            `connectionSql ${conn} ${res.status}: ${JSON.stringify(json)}`,
         );
      return json;
   }

   /** Query a model, returning both the compiled SQL and the row values. */
   async query(
      pkg: string,
      modelPath: string,
      spec: {
         query?: string;
         sourceName?: string;
         queryName?: string;
         givens?: Record<string, unknown>;
         /** The published version to query; omitted, the package's latest. */
         versionId?: string;
      },
   ): Promise<QueryOutcome> {
      const url = this.pkgUrl(pkg, `/models/${modelPath}/query`);
      // `servedFrom` rides the response ENVELOPE, beside `result`, not inside
      // the result JSON — so the envelope is kept rather than unwrapped here.
      const post = async (
         compactJson: boolean,
      ): Promise<{ result: string; servedFrom?: string }> => {
         const res = await fetch(url, {
            method: "POST",
            headers: { "content-type": "application/json" },
            body: JSON.stringify({ ...spec, compactJson }),
         });
         const json = (await res.json()) as {
            result?: string;
            servedFrom?: string | null;
            error?: string;
         };
         if (!res.ok)
            throw new Error(
               `query ${pkg}/${modelPath} ${res.status}: ${json.error ?? JSON.stringify(json)}`,
            );
         // Null and absent collapse: both mean "no routing decision is
         // reported", and a scenario asserts this positively (`storage`)
         // rather than by absence, so nothing downstream tells them apart.
         return {
            result: json.result ?? "",
            servedFrom: json.servedFrom ?? undefined,
         };
      };
      const fullRes = await post(false);
      const compactRes = await post(true);
      const full = fullRes.result;
      const compact = compactRes.result;
      const sql = (JSON.parse(full) as { sql?: string }).sql ?? "";
      const servedFrom = fullRes.servedFrom;
      let rows: Record<string, unknown>[] = [];
      try {
         const parsed = JSON.parse(compact);
         rows = Array.isArray(parsed) ? parsed : [];
      } catch {
         rows = [];
      }
      return { sql, rows, raw: full, servedFrom };
   }

   /** Query, tolerating failure — returns the error string instead of throwing. */
   async tryQuery(
      pkg: string,
      modelPath: string,
      spec: {
         query?: string;
         sourceName?: string;
         queryName?: string;
         givens?: Record<string, unknown>;
         versionId?: string;
      },
   ): Promise<
      { ok: true; outcome: QueryOutcome } | { ok: false; error: string }
   > {
      try {
         return { ok: true, outcome: await this.query(pkg, modelPath, spec) };
      } catch (e) {
         return { ok: false, error: (e as Error).message };
      }
   }
}
