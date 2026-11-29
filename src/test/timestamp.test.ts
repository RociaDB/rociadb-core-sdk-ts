import assert from "node:assert/strict";
import test from "node:test";
import { RociaDbError } from "../errors.js";
import { FileTimestamp, parseRfc3339 } from "../timestamp.js";

const nanos = (raw: string): bigint => new FileTimestamp(raw).unixNanos();

test("asString, toString and toJSON hand back the raw string, whatever it is", () => {
  const timestamp = new FileTimestamp("not a date at all");
  assert.equal(timestamp.asString(), "not a date at all");
  assert.equal(String(timestamp), "not a date at all");
  assert.equal(JSON.stringify({ at: timestamp }), '{"at":"not a date at all"}');
});

test("parses Z, lower-case z, offsets and the space and lower-case t separators", () => {
  assert.equal(nanos("1970-01-01T00:00:00Z"), 0n);
  assert.equal(nanos("1970-01-01t00:00:01z"), 1_000_000_000n);
  assert.equal(nanos("1970-01-01 01:00:00+01:00"), 0n);
  assert.equal(nanos("1969-12-31T19:00:00-05:00"), 0n);
  assert.equal(new FileTimestamp("2024-02-29T12:34:56Z").toDate().toISOString(), "2024-02-29T12:34:56.000Z");
});

test("fractional seconds: any length, the first nine digits kept and the rest truncated", () => {
  assert.equal(nanos("1970-01-01T00:00:00.5Z"), 500_000_000n);
  assert.equal(nanos("1970-01-01T00:00:00.123456789Z"), 123_456_789n);
  assert.equal(nanos("1970-01-01T00:00:00.1234567899999Z"), 123_456_789n);
  assert.equal(new FileTimestamp("2021-01-02T03:04:05.678+00:00").toDate().getUTCMilliseconds(), 678);
});

test("an instant before 1970 is negative, and toDate floors it", () => {
  assert.equal(nanos("1969-12-31T23:59:59Z"), -1_000_000_000n);
  assert.equal(nanos("1969-12-31T23:59:59.5Z"), -500_000_000n);
  assert.equal(new FileTimestamp("1969-12-31T23:59:59.9995Z").toDate().toISOString(), "1969-12-31T23:59:59.999Z");
  assert.equal(new FileTimestamp("0001-01-01T00:00:00Z").toDate().toISOString(), "0001-01-01T00:00:00.000Z");
});

test("agrees with Date.parse across a spread of valid instants", () => {
  for (const raw of ["2000-01-01T00:00:00Z", "2100-12-31T23:59:59Z", "1900-03-01T00:00:00Z", "2026-11-29T09:48:00+05:30"]) {
    assert.equal(new FileTimestamp(raw).toDate().getTime(), Date.parse(raw), raw);
  }
});

test("rejects every malformed or out-of-range value, a missing offset included", () => {
  for (const [raw, problem] of [
    ["2024-01-01T00:00:00", /offset/],
    ["2024-01-01", /expected YYYY-MM-DD/],
    ["2024/01/01T00:00:00Z", /expected YYYY-MM-DD/],
    ["2024-01-01X00:00:00Z", /expected YYYY-MM-DD/],
    ["2024-13-01T00:00:00Z", /month/],
    ["2023-02-29T00:00:00Z", /day/],
    ["2024-04-31T00:00:00Z", /day/],
    ["2024-01-01T24:00:00Z", /hour/],
    ["2024-01-01T00:60:00Z", /minute/],
    ["2016-12-31T23:59:60Z", /leap second/],
    ["2024-01-01T00:00:00.Z", /decimal point/],
    ["2024-01-01T00:00:00+24:00", /offset hour/],
    ["2024-01-01T00:00:00+01:60", /offset minute/],
    ["2024-01-01T00:00:00+0100", /offset/],
    ["2024-01-01T00:00:00Zjunk", /offset/],
    ["２０２４-01-01T00:00:00Z", /expected YYYY-MM-DD/],
  ] as const) {
    assert.equal(typeof parseRfc3339(raw), "string", raw);
    assert.throws(() => new FileTimestamp(raw).unixNanos(), (error: unknown) => {
      assert.ok(error instanceof RociaDbError);
      assert.equal(error.kind, "decode");
      assert.equal(error.context, "file timestamp");
      assert.match(error.message, problem, raw);
      return true;
    });
    assert.throws(() => new FileTimestamp(raw).toDate(), (error: unknown) => (error as RociaDbError).kind === "decode");
  }
});

test("the quoted value in an error is bounded", () => {
  assert.throws(() => new FileTimestamp("x".repeat(500)).unixNanos(), (error: unknown) => {
    assert.ok(error instanceof RociaDbError);
    assert.match(error.message, /\(truncated\)/);
    assert.ok(error.message.length < 200);
    return true;
  });
});
