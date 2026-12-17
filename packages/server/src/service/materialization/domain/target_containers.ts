// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * The container (a BigQuery dataset, a schema) a database table's `name=`
 * places it in, and whether its warehouse holds it: read once per connection
 * and container when a package is planned (run/target_container_read.ts), so
 * a table whose container does not exist is refused at plan
 * (`container_not_found`) rather than failing its build.
 *
 * Types and pure helpers only.
 */

import type { Connection } from "@malloydata/malloy";
import { capabilitiesOf } from "./dialect";

/** One container a database table's `name=` names, on its connection. */
export interface TargetContainer {
   connectionName: string;
   /**
    * Every segment of the `name=` before the table's own, as written: a
    * dataset or schema (`analytics`), or a project and dataset, or a
    * database and schema (`proj.analytics`).
    */
   container: string;
}

/** A target container's key in its readings. */
export function targetContainerKey(target: TargetContainer): string {
   return JSON.stringify([target.connectionName, target.container]);
}

/**
 * What a read of one container found. `found` and `unread` refuse nothing:
 * a read that failed (permissions, network, a timeout), or a dialect this
 * read does not check, fails open, and the build finds out. `notFound`: the
 * warehouse holds no such container. `otherLocation`: a BigQuery dataset in
 * another location than the connection declares, which no query of the
 * connection's can write into.
 */
export type TargetContainerReading =
   | {
        found: true;
        /**
         * BigQuery: the dataset's default collation (`und:ci`), which a
         * table created in it without one takes; absent when it sets none.
         */
        defaultCollation?: string;
        /**
         * BigQuery: the dataset's location (`US`, `europe-west1`), which the
         * plan compares across the datasets one build reads
         * (`cross_connection_location`); absent when the read names none.
         */
        location?: string;
     }
   | { unread: true }
   | {
        notFound: true;
        /** The BigQuery project read (the billing project), when the container did not name one. */
        project?: string;
     }
   | { otherLocation: { location: string; expected: string } };

/** Readings by {@link targetContainerKey}. */
export type TargetContainerReadings = Record<string, TargetContainerReading>;

/** What a container read needs of a connection. */
export type TargetContainerConnection = Pick<
   Connection,
   "runSQL" | "dialectName"
>;

/**
 * Reads target containers on the main thread (run/target_container_read.ts).
 * The package-load pool answers a worker's request with the one its job was
 * handed, so it imports no run/ code.
 */
export type TargetContainerReader = (args: {
   containers: readonly TargetContainer[];
   connection: (connectionName: string) => Promise<TargetContainerConnection>;
}) => Promise<TargetContainerReadings>;

/**
 * The container of a database table name (`ds.t`, `proj.ds.t`): every
 * segment before the last, or undefined for a bare name, which lands in the
 * connection's default schema or dataset.
 */
export function containerOfTableName(name: string): string | undefined {
   const dot = name.lastIndexOf(".");
   return dot > 0 ? name.slice(0, dot) : undefined;
}

/**
 * Why a table's container refuses it, and what fixes it: the words of a
 * `container_not_found` refusal, and of the build's own check
 * (`ContainerNotFoundError`).
 */
export function missingContainerReason(
   target: TargetContainer,
   dialect: string,
   reading:
      | { notFound: true; project?: string }
      | { otherLocation: { location: string; expected: string } },
): string {
   const kind =
      capabilitiesOf(dialect).containerCatalog === "dataset"
         ? "dataset"
         : "schema";
   const where = `its name= places its table in ${kind} "${target.container}"`;
   if ("otherLocation" in reading) {
      const { location, expected } = reading.otherLocation;
      return (
         `${where}, which is in location "${location}", but connection ` +
         `"${target.connectionName}" runs its queries in "${expected}"; ` +
         `create the ${kind} in "${expected}", or change name= to a ${kind} ` +
         `there`
      );
   }
   const project = reading.project ? ` (project "${reading.project}")` : "";
   return (
      `${where}${project}, which connection "${target.connectionName}" does ` +
      `not hold, and no build creates one; create the ${kind}, or change ` +
      `name= to one that exists`
   );
}

/**
 * The containers (BigQuery datasets) a database build reads on its own
 * connection, from the tables it reads: each table's container, or none for
 * a bare name. Only a dialect whose containers are datasets with a location
 * is read; any other reads none.
 */
export function readContainersOf(
   build: { connectionName: string; dialectName: string },
   reads: readonly { connectionName: string; table: string }[],
): TargetContainer[] {
   if (capabilitiesOf(build.dialectName).containerCatalog !== "dataset") {
      return [];
   }
   const out = new Map<string, TargetContainer>();
   for (const read of reads) {
      if (read.connectionName !== build.connectionName) continue;
      // A path quoted whole (`` `proj.ds.t` ``) splits like an unquoted one.
      const table = /^`[^`]*`$/.test(read.table)
         ? read.table.slice(1, -1)
         : read.table;
      const container = containerOfTableName(table);
      if (!container) continue;
      const target = { connectionName: build.connectionName, container };
      out.set(targetContainerKey(target), target);
   }
   return [...out.values()];
}

/** One location a build reads, with the containers read there. */
export interface ReadLocation {
   location: string;
   containers: string[];
}

/**
 * The distinct locations of `containers`, as `readings` found them, in the
 * order first read; compared case-insensitively (`US`, `us`). A container
 * not read, unread, not found, or read with no location adds none: an
 * unknown location is not a mismatch.
 */
export function readLocationsOf(
   containers: readonly TargetContainer[],
   readings: TargetContainerReadings,
): ReadLocation[] {
   const out = new Map<string, ReadLocation>();
   for (const target of containers) {
      const reading = readings[targetContainerKey(target)];
      const location =
         reading === undefined
            ? undefined
            : "found" in reading
              ? reading.location
              : "otherLocation" in reading
                ? reading.otherLocation.location
                : undefined;
      if (!location) continue;
      const key = location.toLowerCase();
      const at = out.get(key) ?? { location, containers: [] };
      at.containers.push(target.container);
      out.set(key, at);
   }
   return [...out.values()];
}

/**
 * Why a build whose reads span `locations` (two or more) is refused, and
 * what fixes it: the words of a `cross_connection_location` refusal.
 * Publisher never moves a source on its own; the author declares the extract.
 */
export function spanningLocationsReason(
   locations: readonly ReadLocation[],
): string {
   const each = locations
      .map(
         ({ location, containers }) =>
            `location "${location}" (${containers
               .map((c) => `dataset "${c}"`)
               .join(", ")})`,
      )
      .join(" and ");
   return (
      `its build reads datasets in ${locations.length} locations, ${each}, ` +
      `and no one query reads across locations, so the build would fail at ` +
      `the warehouse; declare an #(extract) of each side into one database ` +
      `and query the extracts, which read their copies there; no stored ` +
      `table is built over an extract (extract_reader_stored)`
   );
}
