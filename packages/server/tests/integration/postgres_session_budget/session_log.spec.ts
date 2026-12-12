// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/// <reference types="bun-types" />
import { describe, expect, it } from "bun:test";
import {
   isHeldCollationSession,
   longestHandoffOverlap,
   maxOpenAtOnce,
   parseSessionLog,
   type Session,
} from "./session_log";

const session = (
   start: number,
   end?: number,
   statements: string[] = [],
): Session => ({ pid: start, applicationName: "a", start, end, statements });

describe("maxOpenAtOnce", () => {
   it("counts a session that the exit gap shrinks to nothing, inside another", () => {
      // B sits wholly inside A; with a 20 ms gap B's shifted end is before its start.
      expect(maxOpenAtOnce([session(0, 1000), session(500, 515)], 20)).toBe(2);
   });

   it("counts short sessions that start in the same millisecond", () => {
      const five = Array.from({ length: 5 }, () => session(100, 110));
      expect(maxOpenAtOnce(five, 20)).toBe(5);
   });

   it("reads a handoff inside the exit gap as one session", () => {
      expect(maxOpenAtOnce([session(0, 105), session(100, 200)], 10)).toBe(1);
      expect(maxOpenAtOnce([session(0, 105), session(100, 200)], 0)).toBe(2);
   });

   it("counts a session still open", () => {
      expect(maxOpenAtOnce([session(0), session(50, 60)], 0)).toBe(2);
   });
});

describe("longestHandoffOverlap", () => {
   it("is how long the previous session's exit was logged after the next start", () => {
      expect(
         longestHandoffOverlap([
            session(0, 103),
            session(100, 200),
            session(200, 300),
         ]),
      ).toBe(3);
   });
});

describe("parseSessionLog", () => {
   const role = "r1";
   const line = (time: string, pid: number, message: string, level = "LOG") =>
      `2026-11-29 10:00:${time} UTC [${pid}] u=${role} a=app| ${level}:  ${message}`;

   it("reads sessions, their statements, and refused logins", () => {
      const log = [
         line(
            "00.000",
            7,
            "connection authorized: user=r1 database=d application_name=malloy-publisher",
         ),
         line("00.005", 7, "statement: SET TIME ZONE 'UTC'"),
         line("00.010", 7, "statement: BEGIN READ ONLY"),
         line("00.020", 7, "statement: SELECT 1"),
         "\tFROM t",
         line("00.030", 7, "disconnection: session time: 0:00:00.030 user=r1"),
         line(
            "00.040",
            8,
            "connection authorized: user=r1 database=d application_name=x",
         ),
         line("00.041", 8, 'too many connections for role "r1"', "FATAL"),
         `2026-11-29 10:00:00.050 UTC [9] u=other a=app| LOG:  connection authorized: user=other`,
      ].join("\n");
      const parsed = parseSessionLog(log, role);
      expect(parsed.refusals).toHaveLength(1);
      // The refused login logged no disconnection and was never a session.
      expect(parsed.sessions).toHaveLength(1);
      const [s] = parsed.sessions;
      expect(s.applicationName).toBe("malloy-publisher");
      expect(s.end! - s.start).toBe(30);
      expect(s.statements).toEqual([
         "SET TIME ZONE 'UTC'",
         "BEGIN READ ONLY",
         "SELECT 1\nFROM t",
      ]);
      expect(isHeldCollationSession(s)).toBe(true);
   });
});
