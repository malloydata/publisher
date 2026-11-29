// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { spawnSync } from "child_process";

/**
 * Reads the sessions one role opened, closed, and was refused, from the
 * Postgres server's own connection log (`log_connections` and
 * `log_disconnections`). The log is the oracle: it records every session the
 * server accepted and every login it refused, including a refusal a client
 * retry later recovered from, so nothing Publisher reports about itself is
 * trusted.
 */

/** The `log_line_prefix` `parseSessionLog` reads. */
export const LOG_LINE_PREFIX = "%m [%p] u=%u a=%a| ";

const LINE =
   /^(\d{4}-\d{2}-\d{2}) (\d{2}:\d{2}:\d{2}\.\d{3}) \S+ \[(\d+)\] u=(\S*) a=(.*?)\| (\w+):\s+(.*)$/;

export interface Session {
   pid: number;
   applicationName: string;
   /** Epoch ms of `connection authorized`. */
   start: number;
   /** Epoch ms of `disconnection`; undefined while still open. */
   end?: number;
   /** The statements it ran, when the role logs them (`log_statement`). */
   statements: string[];
}

export interface SessionLog {
   sessions: Session[];
   /** Epoch ms of each login refused with `too many connections for role`. */
   refusals: number[];
}

/** The sessions and refusals `role` has in `log` (the server's stderr). */
export function parseSessionLog(log: string, role: string): SessionLog {
   const open = new Map<number, Session>();
   const sessions: Session[] = [];
   const refusals: number[] = [];
   // The statement a tab-indented continuation line belongs to, if any.
   let continuing: { session: Session; index: number } | undefined;
   for (const raw of log.split("\n")) {
      if (raw.startsWith("\t")) {
         if (continuing) {
            const { session, index } = continuing;
            session.statements[index] += `\n${raw.slice(1)}`;
         }
         continue;
      }
      continuing = undefined;
      const m = LINE.exec(raw.trimEnd());
      if (!m) continue;
      const [, day, time, pidText, user, app, level, message] = m;
      if (user !== role) continue;
      const at = Date.parse(`${day}T${time}Z`);
      const pid = Number(pidText);
      if (level === "LOG" && message.startsWith("connection authorized:")) {
         const appMatch = /application_name=(\S+)/.exec(message);
         const session: Session = {
            pid,
            applicationName: appMatch?.[1] ?? app,
            start: at,
            statements: [],
         };
         open.set(pid, session);
         sessions.push(session);
      } else if (level === "LOG" && message.startsWith("disconnection:")) {
         const session = open.get(pid);
         if (session) {
            session.end = at;
            open.delete(pid);
         }
      } else if (
         level === "LOG" &&
         /^(statement|execute [^:]*):/.test(message)
      ) {
         const session = open.get(pid);
         if (session) {
            session.statements.push(message.replace(/^[^:]*:\s*/, ""));
            continuing = { session, index: session.statements.length - 1 };
         }
      } else if (
         level === "FATAL" &&
         message.startsWith("too many connections for role")
      ) {
         refusals.push(at);
         // Postgres logs `connection authorized` before it checks the role's
         // limit, and logs no disconnection for a login it then refuses, so
         // that entry was never a session.
         const refused = open.get(pid);
         if (refused) {
            open.delete(pid);
            sessions.splice(sessions.indexOf(refused), 1);
         }
      }
   }
   return { sessions, refusals };
}

/**
 * The most sessions open at the same moment. A session counts as closed
 * `exitGapMs` before the server logged its exit: the pool ends a session and
 * opens the next one at once, and the server logs the old one's exit a moment
 * later, so a handoff would otherwise read as two sessions open together.
 */
export function maxOpenAtOnce(sessions: Session[], exitGapMs: number): number {
   const events: [number, number][] = [];
   for (const s of sessions) {
      const end = s.end === undefined ? Infinity : s.end - exitGapMs;
      if (end <= s.start) {
         // Open for an instant, so it still overlaps whatever is open at its
         // start. Ending it at its own start would sort its close before its
         // open and drop it from the count.
         events.push([s.start, 1], [s.start + 0.5, -1]);
         continue;
      }
      events.push([s.start, 1], [end, -1]);
   }
   // At the same instant a close is applied before an open.
   events.sort((a, b) => a[0] - b[0] || a[1] - b[1]);
   let open = 0;
   let max = 0;
   for (const [, delta] of events) {
      open += delta;
      max = Math.max(max, open);
   }
   return max;
}

/**
 * The longest overlap between consecutive sessions: how long after the next
 * session started the server logged the previous one's exit. Measured on
 * traffic known to be one session at a time, it is the exit gap.
 */
export function longestHandoffOverlap(sessions: Session[]): number {
   const byStart = [...sessions].sort((a, b) => a.start - b.start);
   let longest = 0;
   for (let i = 1; i < byStart.length; i++) {
      const prevEnd = byStart[i - 1].end;
      if (prevEnd === undefined) continue;
      longest = Math.max(longest, prevEnd - byStart[i].start);
   }
   return longest;
}

/**
 * Whether `session` is a held collation session: it opens the read-only
 * transaction each collation read runs in (after the connection's own setup
 * SQL). Needs the role's `log_statement`, which the spec sets.
 */
export function isHeldCollationSession(session: Session): boolean {
   return session.statements.some((s) => s.startsWith("BEGIN READ ONLY"));
}

/** Reads the container's log through `docker logs`. */
export function dockerLogReader(container: string): () => string {
   return () => {
      // `docker logs` writes the container's stderr, where Postgres logs, to
      // its own stderr.
      const out = spawnSync("docker", ["logs", container], {
         encoding: "utf8",
         maxBuffer: 256 * 1024 * 1024,
      });
      if (out.status !== 0) {
         throw new Error(
            `docker logs ${container} failed (${out.status}): ${out.stderr}`,
         );
      }
      return `${out.stdout}\n${out.stderr}`;
   };
}

/** A short report of the sessions open around the busiest moment. */
export function describeSessions(sessions: Session[]): string {
   return sessions
      .map(
         (s) =>
            `pid ${s.pid} app=${s.applicationName || "(none)"} ` +
            `${new Date(s.start).toISOString()} -> ` +
            `${s.end === undefined ? "open" : new Date(s.end).toISOString()}` +
            (s.statements.length
               ? `\n    ${s.statements.map((q) => q.replace(/\s+/g, " ").slice(0, 160)).join("\n    ")}`
               : ""),
      )
      .join("\n");
}
