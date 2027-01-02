// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { expect, it } from "bun:test";
import type { Connection } from "@malloydata/malloy";
import { OpenedOnce } from "./opened_once";

const connectionThat = (test: () => Promise<void>) =>
   ({ test }) as unknown as Connection;

it("asks each connection of an environment once whether it answers", async () => {
   let asked = 0;
   const connection = connectionThat(async () => void asked++);
   const opened = new OpenedOnce();
   const open = (environment: string, name?: string) =>
      opened.open(environment, name, async () => connection);
   await Promise.all([open("shop", "db"), open("shop", "db")]);
   expect(await open("shop", "db")).toBe(connection);
   expect(asked).toBe(1);
   await open("other", "db");
   expect(asked).toBe(2);
   // Each package has its own.
   await open("shop", "duckdb");
   await open("shop");
   expect(asked).toBe(2);
});

it("does not wait again for one that did not answer", async () => {
   let opens = 0;
   const opened = new OpenedOnce(20);
   const open = () =>
      opened.open("shop", "db", async () => {
         opens++;
         return connectionThat(() => new Promise(() => {}));
      });
   await expect(open()).rejects.toThrow();
   // At once: before any timer fires.
   const timer = new Promise((resolve) => setTimeout(resolve, 0, "waited"));
   const again = open().catch(() => "refused");
   expect(await Promise.race([again, timer])).toBe("refused");
   expect(opens).toBe(1);
});

it("does not wait again for one that opened and left a read unanswered, until it is asked again", async () => {
   const opened = new OpenedOnce(20);
   const open = () =>
      opened.open("shop", "db", async () => connectionThat(async () => {}));
   await open();
   expect(opened.readMs("shop", "db")).toBe(Infinity);
   opened.leftUnanswered("shop", "db", { since: 0, hadMs: 20, ofMs: 60 });
   await expect(open()).rejects.toThrow('"db" did not answer a read');
   expect(opened.readMs("shop", "db")).toBe(20);
   expect(opened.isLate("shop", "db")).toBe(true);
   expect(opened.isLate("shop", "other")).toBe(false);

   opened.askAgain();
   await open();
   expect(opened.readMs("shop", "db")).toBe(20);
});

it("takes no connection for away that answered a read meanwhile, or whose read had too little time", async () => {
   const opened = new OpenedOnce(20);
   const open = () =>
      opened.open("shop", "db", async () => connectionThat(async () => {}));
   const since = Date.now();
   opened.leftUnanswered("shop", "db", { since, hadMs: 5, ofMs: 60 });
   await open();
   opened.answeredRead("shop", "db");
   opened.leftUnanswered("shop", "db", { since, hadMs: 60, ofMs: 60 });
   await open();
   expect(opened.isLate("shop", "db")).toBe(false);

   const later = Date.now() + 1;
   opened.leftUnanswered("shop", "db", { since: later, hadMs: 60, ofMs: 60 });
   await expect(open()).rejects.toThrow('"db" did not answer a read');
   // The read that was given up is answered after all.
   opened.answeredRead("shop", "db");
   await open();
   expect(opened.readMs("shop", "db")).toBe(Infinity);
   expect(opened.isLate("shop", "db")).toBe(false);
});
