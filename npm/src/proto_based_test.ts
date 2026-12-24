// Copyright 2023 the Deno authors. All rights reserved. MIT license.

import { assertEquals } from "https://deno.land/std@0.208.0/assert/assert_equals.ts";
import { compareBytes } from "./bytes.ts";
import { packKey } from "./kv_key.ts";
import { KvKey, KvListOptions } from "./kv_types.ts";
import { ProtoBasedKv } from "./proto_based.ts";
import {
  AtomicWriteOutput,
  SnapshotRead,
  SnapshotReadOutput,
} from "./proto/messages/com/deno/kv/datapath/index.ts";

// serves snapshot reads from a fixed set of keys, like the remote and napi clients' backends
class StubKv extends ProtoBasedKv {
  reads = 0;
  private readonly keys: Uint8Array[];

  constructor(keys: KvKey[]) {
    super(false, () => undefined, () => new Uint8Array());
    this.keys = keys.map(packKey).sort(compareBytes);
  }

  protected snapshotRead(req: SnapshotRead): Promise<SnapshotReadOutput> {
    // bound the number of reads, so an endless loop fails instead of hanging
    if (++this.reads > 10) throw new Error("list did not finish");
    return Promise.resolve({
      ranges: req.ranges.map(({ start, end, limit, reverse }) => {
        const keys = this.keys.filter((v) =>
          compareBytes(v, start) >= 0 && compareBytes(v, end) < 0
        );
        if (reverse) keys.reverse();
        return {
          values: keys.slice(0, limit).map((key) => ({
            key,
            value: new Uint8Array(),
            encoding: "VE_BYTES" as const,
            versionstamp: new Uint8Array(10),
          })),
        };
      }),
      readDisabled: false,
      readIsStronglyConsistent: true,
      status: "SR_SUCCESS",
    });
  }

  protected atomicWrite(): Promise<AtomicWriteOutput> {
    throw new Error("not implemented");
  }
  protected listenQueue_(): Promise<void> {
    throw new Error("not implemented");
  }
  protected watch_(): never {
    throw new Error("not implemented");
  }
  protected close_() {}
}

Deno.test({
  name: "proto-based list with a prefix leaves out the prefix key itself",
  fn: async () => {
    const kv = new StubKv([["a"], ["a", 1], ["a", 2]]);
    const list = async (options: KvListOptions) => {
      kv.reads = 0;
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
  },
});
