// A client agent for the rolling-upgrade compatibility suite: one @melangedb/client connection,
// driven over JSON lines on standard input, answering one line per request on standard output. It
// speaks the same protocol as the C# agent (tools/MelangeDB.Compat.Client/Program.cs). The driver
// installs the client release under test beside this file, so the import below resolves to it.
import { createInterface } from "node:readline";
import { readFileSync } from "node:fs";
import { MelangeClient, arg, encodeArguments, Identity } from "@melangedb/client";

const clientVersion = JSON.parse(
  readFileSync(new URL("./node_modules/@melangedb/client/package.json", import.meta.url), "utf8")).version;

let client = null;
const subscriptions = new Map();
const errors = [];
let disconnects = 0;
let reconnects = 0;

function write(message) {
  process.stdout.write(JSON.stringify(message) + "\n");
}

function hex(bytes) {
  return Array.from(bytes, (b) => b.toString(16).padStart(2, "0")).join("");
}

function render(value) {
  if (value === null || value === undefined) return null;
  if (value instanceof Identity) return value.toString();
  if (value instanceof Uint8Array) return hex(value);
  if (typeof value === "object" && "micros" in value) return String(value.micros);
  return String(value);
}

function encode(args) {
  return encodeArguments((args ?? []).map((a) =>
    "i" in a ? arg.int64(BigInt(a.i)) : "u" in a ? arg.uint64(BigInt(a.u)) : arg.string(a.s)));
}

function withTimeout(promise, ms) {
  let timer;
  return Promise.race([
    promise,
    new Promise((_, reject) => {
      timer = setTimeout(() => reject(Object.assign(new Error("The request did not complete in time."), { code: "agent_timeout" })), ms);
    }),
  ]).finally(() => clearTimeout(timer));
}

async function handle(request) {
  switch (request.op) {
    case "connect": {
      client = new MelangeClient({
        url: request.url,
        token: request.token,
        reconnect: request.reconnect ? { initialDelayMs: 200, maxDelayMs: 2000 } : undefined,
      });
      client.onDisconnected(() => disconnects++);
      client.onReconnected(() => reconnects++);
      client.onError((error) => errors.push(`${error.code}: ${error.message}`));
      await client.connect();
      return { ok: true, protocol: client.protocolVersion, identity: client.identity.toString() };
    }
    case "call": {
      const lsn = await client.callReducer(request.reducer, encode(request.args));
      return { ok: true, lsn: String(lsn) };
    }
    case "producer": {
      const reply = await client.callProducer(request.name, encode(request.args));
      const payload = reply.payload;
      // One tagged value: 2 is Int64, 3 is UInt64, each eight bytes little-endian.
      const value = payload.length === 9 && (payload[0] === 2 || payload[0] === 3)
        ? new DataView(payload.buffer, payload.byteOffset + 1, 8).getBigInt64(0, true).toString()
        : hex(payload);
      return { ok: true, value };
    }
    case "subscribe": {
      const subscription = await client.subscribe(request.sql);
      subscriptions.set(request.name, subscription);
      return { ok: true, count: subscription.count };
    }
    case "rows": {
      const subscription = subscriptions.get(request.name);
      const rows = [];
      for (const row of subscription.rows.values()) {
        const columns = {};
        for (const [column, value] of Object.entries(row.columns)) columns[column] = render(value);
        rows.push(columns);
      }
      return { ok: true, rows, inconsistencies: subscription.inconsistencies ?? 0 };
    }
    case "status":
      return {
        ok: true,
        connected: client?.isConnected ?? false,
        reconnecting: false,
        disconnects,
        reconnects,
        reconnectFailures: 0,
        errors,
      };
    case "reconnect":
      return { ok: true, resumed: await client.reconnect() };
    case "close":
      client?.close();
      return { ok: true };
    default:
      return { ok: false, code: "bad_request", message: `Unknown op '${request.op}'.` };
  }
}

write({ event: "ready", client: "typescript", version: clientVersion });
const lines = createInterface({ input: process.stdin });
for await (const line of lines) {
  if (line.length === 0) continue;
  const request = JSON.parse(line);
  let answer;
  try {
    answer = await withTimeout(handle(request), request.timeoutMs ?? 30000);
  } catch (error) {
    answer = { ok: false, code: error.code ?? "agent_exception", message: String(error.message ?? error) };
  }
  write({ ...answer, id: request.id ?? 0 });
  if (request.op === "close") break;
}

process.exit(0);
