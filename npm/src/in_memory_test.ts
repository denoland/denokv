// Copyright 2023 the Deno authors. All rights reserved. MIT license.

import { assertEquals } from "https://deno.land/std@0.208.0/assert/assert_equals.ts";
import { makeInMemoryService } from "./in_memory.ts";
import { KvKey, KvListOptions } from "./kv_types.ts";

Deno.test({
  name: "in-memory list with a prefix leaves out the prefix key itself",
  fn: async () => {
    const kv = await makeInMemoryService().openKv();
    await kv.set(["a"], "a");
    await kv.set(["a", 1], "a_1");
    await kv.set(["a", 2], "a_2");

    // bound the number of reads, so an endless loop fails instead of hanging
    // deno-lint-ignore no-explicit-any
    const inner = kv as any;
    const listRows = inner.listRows.bind(inner);
    let reads = 0;
    inner.listRows = (...args: unknown[]) => {
      if (++reads > 10) throw new Error("list did not finish");
      return listRows(...args);
    };

    const list = async (options: KvListOptions) => {
      reads = 0;
      const keys: KvKey[] = [];
      for await (const { key } of kv.list({ prefix: ["a"] }, options)) {
        keys.push(key);
      }
      return keys;
    };
    assertEquals(await list({}), [["a", 1], ["a", 2]]);
    assertEquals(await list({ reverse: true }), [["a", 2], ["a", 1]]);
    assertEquals(await list({ limit: 1 }), [["a", 1]]);
    assertEquals(await list({ batchSize: 1 }), [["a", 1], ["a", 2]]);
    assertEquals(await list({ batchSize: 1, reverse: true }), [
      ["a", 2],
      ["a", 1],
    ]);
    kv.close();
  },
});
