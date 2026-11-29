import assert from "node:assert/strict";
import { test } from "node:test";
import { InterpolationBuffer, TableCache, Subscription, type CachedRow, type TableCodec } from "../src/index.js";

// The interpolation buffer (road-to-0.6 phase 37, C7.5): a delay line that answers with the two
// states around render time and leaves the curve to the caller. On an injected clock, so every
// time below is exact.

function create(maxStatesPerRow?: number): { buffer: InterpolationBuffer<number, number>; clock: { t: number } } {
  const clock = { t: 0 };
  const buffer = new InterpolationBuffer<number, number>({ delayMs: 100, now: () => clock.t, ...(maxStatesPerRow === undefined ? {} : { maxStatesPerRow }) });
  return { buffer, clock };
}

test("render time runs a delay behind and falls between two states", () => {
  const { buffer, clock } = create();
  buffer.push(1, 10);
  clock.t = 50;
  buffer.push(1, 20);
  clock.t = 100;
  buffer.push(1, 30);

  clock.t = 175;
  const sample = buffer.sample(1);
  assert.ok(sample);
  assert.equal(sample.renderTime, 75);
  assert.deepEqual([sample.from.row, sample.from.at], [20, 50]);
  assert.deepEqual([sample.to.row, sample.to.at], [30, 100]);
  assert.equal(sample.fraction, 0.5);
  assert.equal(sample.pastNewest, false);
});

test("a gap longer than the delay answers with the two newest states and a fraction past one", () => {
  const { buffer, clock } = create();
  buffer.push(1, 10);
  clock.t = 50;
  buffer.push(1, 20);
  clock.t = 200;
  const sample = buffer.sample(1);
  assert.ok(sample);
  assert.deepEqual([sample.from.row, sample.to.row], [10, 20]);
  assert.equal(sample.pastNewest, true);
  assert.equal(sample.fraction, 2);
});

test("one state is both ends with a fraction of zero", () => {
  const { buffer, clock } = create();
  buffer.push(1, 10);
  clock.t = 500;
  const sample = buffer.sample(1);
  assert.ok(sample);
  assert.deepEqual(sample.from, sample.to);
  assert.equal(sample.fraction, 0);
});

test("a row younger than the delay is not shown yet", () => {
  const { buffer, clock } = create();
  clock.t = 1_000;
  buffer.push(1, 10);
  clock.t = 1_099;
  assert.equal(buffer.sample(1), undefined);
  clock.t = 1_100;
  assert.equal(buffer.sample(1)?.from.row, 10);
});

test("a deleted row is shown until render time reaches its deletion, then forgotten", () => {
  const { buffer, clock } = create();
  buffer.push(1, 10);
  clock.t = 50;
  buffer.push(1, 20);
  clock.t = 80;
  buffer.remove(1);

  clock.t = 160;
  const before = buffer.sample(1);
  assert.deepEqual([before?.from.row, before?.to.row], [10, 20]);
  clock.t = 180;
  assert.equal(buffer.sample(1), undefined);
  assert.equal(buffer.size, 0);
});

test("a row deleted and inserted again is absent between", () => {
  const { buffer, clock } = create();
  buffer.push(1, 10);
  clock.t = 50;
  buffer.remove(1);
  clock.t = 70;
  buffer.push(1, 99);
  assert.ok(buffer.sample(1, 40));
  assert.equal(buffer.sample(1, 60), undefined);
  assert.deepEqual([buffer.sample(1, 80)?.from.row, buffer.sample(1, 80)?.to.row], [99, 99]);
});

test("states no later sample can need are pruned, and the cap bounds the rest", () => {
  const { buffer, clock } = create();
  for (let step = 0; step < 50; step++) {
    clock.t = step * 10;
    buffer.push(1, step);
  }

  const sample = buffer.sample(1);
  assert.deepEqual([sample?.from.row, sample?.to.row, sample?.fraction], [39, 40, 0]);
  assert.ok(buffer.sample(1, 385));
  assert.equal(buffer.sample(1, 375), undefined);

  const capped = create(4).buffer;
  for (let step = 0; step < 50; step++) capped.push(2, step, 10_000 + step);
  assert.equal(capped.sample(2, 10_046)?.from.row, 46);
  assert.equal(capped.sample(2, 10_045), undefined);
});

test("a time behind the newest state counts as the newest", () => {
  const { buffer } = create();
  buffer.push(1, 10, 100);
  buffer.push(1, 20, 50);
  const sample = buffer.sample(1, 100);
  assert.deepEqual([sample?.from.row, sample?.to.row, sample?.from.at, sample?.to.at], [10, 20, 100, 100]);
});

interface Mover {
  Id: bigint;
  X: number;
}

const movers: TableCodec<Mover> = {
  tableName: "Mover",
  conflated: true,
  columns: [["Id", 8], ["X", 6]],
  create: (values) => ({ Id: values["Id"] as bigint, X: values["X"] as number }),
  encodeKey: () => new Uint8Array(),
};

test("fed from a typed cache, it records every state the cache reaches, until detached", () => {
  const cache = new TableCache(movers);
  const clock = { t: 0 };
  const buffer = new InterpolationBuffer<string, Mover>({ delayMs: 100, now: () => clock.t });
  const fire = (kind: "insert" | "update" | "delete", row: Mover): void => {
    // The cache's listeners, as the binding would invoke them.
    const listeners = (cache as unknown as { insertListeners: Set<(r: Mover) => void>; updateListeners: Set<(a: Mover, b: Mover) => void>; deleteListeners: Set<(r: Mover) => void> });
    if (kind === "insert") for (const l of listeners.insertListeners) l(row);
    else if (kind === "update") for (const l of listeners.updateListeners) l(row, row);
    else for (const l of listeners.deleteListeners) l(row);
  };

  const stop = buffer.feedFrom(cache, (m) => m.Id.toString());
  fire("insert", { Id: 1n, X: 10 });
  clock.t = 50;
  fire("update", { Id: 1n, X: 20 });
  clock.t = 125;
  const sample = buffer.sample("1");
  assert.deepEqual([sample?.from.row.X, sample?.to.row.X], [10, 20]);
  assert.equal(sample?.fraction, 0.5);

  fire("delete", { Id: 1n, X: 20 });
  clock.t = 300;
  assert.equal(buffer.sample("1"), undefined);
  stop();
  fire("insert", { Id: 1n, X: 30 });
  assert.equal(buffer.size, 0);
});

test("fed from an untyped subscription, it seeds from the rows already held", () => {
  const subscription = new Subscription(1, "SELECT * FROM Mover", null);
  const row = { keyHex: "01" } as unknown as CachedRow;
  subscription.rows.set("01", row);
  const buffer = new InterpolationBuffer<string, CachedRow>({ delayMs: 0, now: () => 0 });
  const stop = buffer.feedFrom(subscription, (r) => r.keyHex);
  assert.equal(buffer.sample("01")?.from.row, row);
  stop();
});
