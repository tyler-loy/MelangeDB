import type { TableCache } from "./cache.js";
import { Subscription, type CachedRow } from "./subscription.js";

/** One state of a row in an {@link InterpolationBuffer}: the row, and when it arrived (milliseconds on the buffer's clock). */
export interface BufferedState<R> {
  readonly row: R;
  readonly at: number;
}

/**
 * The answer to "where is this row at my render time": the two states around it, and how far render
 * time is between them. The buffer does not interpolate. The curve, what to do across a gap, and
 * when to snap instead of blend are the caller's.
 */
export interface InterpolationSample<R> {
  /** The newest state at or before render time; or, past the newest state, the one before it. */
  readonly from: BufferedState<R>;
  /** The next state after `from`; the same state when the row has only one. */
  readonly to: BufferedState<R>;
  /** Now minus the buffer's delay, unless the caller named another time. */
  readonly renderTime: number;
  /**
   * (renderTime − from.at) / (to.at − from.at), unclamped: in [0, 1) between the two states, above
   * 1 when nothing newer than `to` has arrived for longer than the delay, and 0 with one state.
   */
  readonly fraction: number;
  /** Whether render time is past the newest state: a gap longer than the delay. */
  readonly pastNewest: boolean;
}

export interface InterpolationBufferOptions {
  /** How far behind arrival rows are shown, in milliseconds. */
  readonly delayMs: number;
  /** The clock, in milliseconds; `performance.now()` by default. */
  readonly now?: () => number;
  /** The most states kept per row, however rarely the buffer is sampled. At least 2; 32 by default. */
  readonly maxStatesPerRow?: number;
}

interface State<R> {
  readonly row: R | undefined;
  readonly at: number;
  readonly present: boolean;
}

/**
 * A delay line over row states (road-to-0.6 phase 37, and C7.5 in docs/CLIENT-CONFORMANCE.md): each
 * state a row reaches is recorded with the time it arrived, and {@link sample} answers with the two
 * states around the render time, which is now minus the delay. Showing rows a fixed delay behind the
 * wire is what lets a game move them smoothly between updates that arrive at uneven times, and
 * conflation makes those updates fewer and more uneven still.
 *
 * Deliberately not an interpolator: it never blends values. A row that appeared less than a delay
 * ago is not shown yet, and a deleted row is shown until render time reaches its deletion.
 */
export class InterpolationBuffer<K extends string | number | bigint, R> {
  readonly delayMs: number;
  private readonly now: () => number;
  private readonly maxStatesPerRow: number;
  private readonly rows = new Map<K, State<R>[]>();

  constructor(options: InterpolationBufferOptions) {
    if (!(options.delayMs >= 0)) throw new RangeError("delayMs must be zero or more.");
    const max = options.maxStatesPerRow ?? 32;
    if (!(max >= 2)) throw new RangeError("maxStatesPerRow must be at least 2.");
    this.delayMs = options.delayMs;
    this.now = options.now ?? (() => performance.now());
    this.maxStatesPerRow = max;
  }

  /** The rows the buffer holds states for, deleted rows not yet past render time included. */
  get size(): number {
    return this.rows.size;
  }

  keys(): K[] {
    return [...this.rows.keys()];
  }

  /** Records `row` as `key`'s state from `at` (now by default); a time behind the newest state counts as that state's. */
  push(key: K, row: R, at: number = this.now()): void {
    this.record(key, { row, at, present: true });
  }

  /** Records that `key`'s row is gone from `at` (now by default). */
  remove(key: K, at: number = this.now()): void {
    if (this.rows.has(key)) this.record(key, { row: undefined, at, present: false });
  }

  /**
   * The two states around `renderTime` (now minus the delay by default), or undefined when the row
   * has no state at or before it or was deleted at or before it.
   */
  sample(key: K, renderTime: number = this.now() - this.delayMs): InterpolationSample<R> | undefined {
    const states = this.rows.get(key);
    if (states === undefined) return undefined;
    this.prune(key, states, renderTime);
    if (!this.rows.has(key)) return undefined;

    const at = lastAtOrBefore(states, renderTime);
    if (at < 0 || !states[at]!.present) return undefined;
    const from = states[at]!;
    const next = states[at + 1];
    if (next !== undefined && next.present) return makeSample(from, next, renderTime);

    // Nothing newer has arrived (or the row is deleted ahead of render time): the two most recent
    // states, so the fraction says how far past the newest render time has run.
    const previous = states[at - 1];
    return previous !== undefined && previous.present ? makeSample(previous, from, renderTime) : makeSample(from, from, renderTime);
  }

  /** Forgets every row. */
  clear(): void {
    this.rows.clear();
  }

  /**
   * Feeds the buffer from a typed table cache or an untyped subscription: every row it holds now,
   * then each insert, update and delete it raises. Returns a function that detaches.
   */
  feedFrom(source: TableCache<R>, keyOf: (row: R) => K): () => void;
  feedFrom(source: Subscription, keyOf: (row: CachedRow) => K): () => void;
  feedFrom(source: TableCache<R> | Subscription, keyOf: ((row: R) => K) | ((row: CachedRow) => K)): () => void {
    if (source instanceof Subscription) {
      const keyOfRow = keyOf as (row: CachedRow) => K;
      const buffer = this as unknown as InterpolationBuffer<K, CachedRow>;
      return attach(
        [
          source.onInsert((row) => buffer.push(keyOfRow(row), row)),
          source.onUpdate((_previous, row) => buffer.push(keyOfRow(row), row)),
          source.onDelete((row) => buffer.remove(keyOfRow(row))),
        ],
        () => {
          for (const row of source.rows.values()) buffer.push(keyOfRow(row), row);
        });
    }

    const keyOfRow = keyOf as (row: R) => K;
    return attach(
      [
        source.onInsert((row) => this.push(keyOfRow(row), row)),
        source.onUpdate((_previous, row) => this.push(keyOfRow(row), row)),
        source.onDelete((row) => this.remove(keyOfRow(row))),
      ],
      () => {
        for (const row of source.rows()) this.push(keyOfRow(row), row);
      });
  }

  private record(key: K, state: State<R>): void {
    let states = this.rows.get(key);
    if (states === undefined) {
      states = [];
      this.rows.set(key, states);
    }

    const newest = states[states.length - 1];
    states.push(newest !== undefined && state.at < newest.at ? { ...state, at: newest.at } : state);
    if (states.length > this.maxStatesPerRow) states.splice(0, states.length - this.maxStatesPerRow);
    this.prune(key, states, this.now() - this.delayMs);
  }

  /** Drops states no sample at `renderTime` or later reads; forgets a row whose deletion render time has reached. */
  private prune(key: K, states: State<R>[], renderTime: number): void {
    const at = lastAtOrBefore(states, renderTime);
    if (at > 1) states.splice(0, at - 1);
    const newest = states[states.length - 1];
    if (newest !== undefined && !newest.present && newest.at <= renderTime) this.rows.delete(key);
  }
}

/** Seeds from the rows already held, after the listeners are on, and returns the detach. */
function attach(stops: readonly (() => unknown)[], seed: () => void): () => void {
  seed();
  return () => {
    for (const stop of stops) stop();
  };
}

function lastAtOrBefore<R>(states: readonly State<R>[], time: number): number {
  for (let i = states.length - 1; i >= 0; i--) if (states[i]!.at <= time) return i;
  return -1;
}

function makeSample<R>(from: State<R>, to: State<R>, renderTime: number): InterpolationSample<R> {
  return {
    from: { row: from.row as R, at: from.at },
    to: { row: to.row as R, at: to.at },
    renderTime,
    fraction: to.at === from.at ? 0 : (renderTime - from.at) / (to.at - from.at),
    pastNewest: renderTime > to.at,
  };
}
