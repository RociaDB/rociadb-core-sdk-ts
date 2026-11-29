import { decodeError, RociaDbError } from "./errors.js";

const FILE_TIMESTAMP_CONTEXT = "file timestamp";
const MAX_QUOTED_TIMESTAMP_CHARS = 64;
const NANOS_PER_SECOND = 1_000_000_000n;

/**
 * One of the two dates on a {@link FileMetadata}: the raw string the server sent, with
 * accessors that parse it on demand.
 *
 * Both dates are `string` on the wire and **nothing in the `.proto` states their
 * format**, so `statFile` never parses them: a server that writes some other format
 * costs a caller one accessor, never the whole call. {@link asString} (and
 * `toString()`, `toJSON()`) hand the raw string back verbatim, whatever it is.
 *
 * {@link toDate} and {@link unixNanos} parse it as **RFC 3339** — a four-digit date, a
 * `T` (either case) or a single space, a 24-hour time, optional fractional seconds of any
 * length (the first nine kept, the rest truncated), and a `Z`, `z` or `±hh:mm` offset —
 * with every field range-checked against the proleptic Gregorian calendar. Anything
 * else, **a missing offset included**, throws a {@link RociaDbError} with `kind:
 * "decode"` and `context: "file timestamp"`. A leap second (`:60`) is rejected, because
 * Unix time has no separate instant for it; an instant before 1970 is supported.
 *
 * Both accessors parse on every call (nothing is cached) and share one parser, so they
 * accept and reject exactly the same strings. `toDate()` keeps millisecond precision, as
 * `Date` does; `unixNanos()` keeps all nine digits.
 */
export class FileTimestamp {
  readonly #raw: string;

  /** Wrap a raw timestamp string. Nothing is validated until an accessor parses it. */
  constructor(raw: string) {
    this.#raw = raw;
  }

  /** The raw string the server sent, verbatim. */
  asString(): string {
    return this.#raw;
  }

  toString(): string {
    return this.#raw;
  }

  toJSON(): string {
    return this.#raw;
  }

  /** Parse the timestamp into a `Date` (millisecond precision). */
  toDate(): Date {
    const nanos = this.unixNanos();
    // Floor division, so an instant before 1970 rounds toward the past like any other.
    let millis = nanos / 1_000_000n;
    if (nanos < 0n && nanos % 1_000_000n !== 0n) millis -= 1n;
    const date = new Date(Number(millis));
    if (Number.isNaN(date.getTime())) {
      throw this.#decodeError("the instant is outside the range a Date can represent");
    }
    return date;
  }

  /** Parse the timestamp into nanoseconds since the Unix epoch (negative before 1970). */
  unixNanos(): bigint {
    const parsed = parseRfc3339(this.#raw);
    if (typeof parsed === "string") throw this.#decodeError(parsed);
    return parsed.seconds * NANOS_PER_SECOND + BigInt(parsed.nanos);
  }

  #decodeError(problem: string): RociaDbError {
    const characters = Array.from(this.#raw);
    const quoted = characters.slice(0, MAX_QUOTED_TIMESTAMP_CHARS).join("");
    const truncated = characters.length > MAX_QUOTED_TIMESTAMP_CHARS ? " (truncated)" : "";
    return decodeError(FILE_TIMESTAMP_CONTEXT, `${JSON.stringify(quoted)}${truncated}: ${problem}`);
  }
}

/** A timestamp accepted where the SDK sends one: a raw string, or a {@link FileTimestamp}. */
export type TimestampInput = string | FileTimestamp;

export function timestampString(value: TimestampInput): string {
  return typeof value === "string" ? value : value.asString();
}

const MISSHAPEN = "expected YYYY-MM-DDThh:mm:ss with a Z or +hh:mm offset";
const OFFSET = "expected a Z or +hh:mm offset at the end";

/**
 * Parse an RFC 3339 timestamp into whole seconds since the epoch plus nanoseconds, or
 * return a description of what is wrong with it. Exported for unit testing.
 */
export function parseRfc3339(raw: string): { seconds: bigint; nanos: number } | string {
  // Only ASCII is legal anywhere in an RFC 3339 timestamp; refusing anything else up
  // front lets every index below address one character per byte.
  if (!/^[\x20-\x7e]*$/.test(raw) || raw.length < 19) return MISSHAPEN;
  if (raw[4] !== "-" || raw[7] !== "-" || raw[13] !== ":" || raw[16] !== ":") return MISSHAPEN;
  const separator = raw[10];
  if (separator !== "T" && separator !== "t" && separator !== " ") return MISSHAPEN;
  const year = digits(raw.slice(0, 4));
  const month = digits(raw.slice(5, 7));
  const day = digits(raw.slice(8, 10));
  const hour = digits(raw.slice(11, 13));
  const minute = digits(raw.slice(14, 16));
  const second = digits(raw.slice(17, 19));
  if (
    year === undefined ||
    month === undefined ||
    day === undefined ||
    hour === undefined ||
    minute === undefined ||
    second === undefined
  ) {
    return MISSHAPEN;
  }
  const fraction = parseFraction(raw.slice(19));
  if (typeof fraction === "string") return fraction;
  const offsetSeconds = parseOffset(fraction.rest);
  if (typeof offsetSeconds === "string") return offsetSeconds;

  if (month < 1 || month > 12) return "month is out of range";
  if (day < 1 || day > daysInMonth(year, month)) return "day is out of range for that month";
  if (hour > 23) return "hour is out of range";
  if (minute > 59) return "minute is out of range";
  if (second > 59) return "second is out of range (a leap second is not accepted)";

  const seconds =
    daysFromCivil(year, month, day) * 86_400n +
    BigInt(hour * 3_600 + minute * 60 + second) -
    BigInt(offsetSeconds);
  return { seconds, nanos: fraction.nanos };
}

function digits(text: string): number | undefined {
  return /^[0-9]+$/.test(text) ? Number(text) : undefined;
}

function parseFraction(rest: string): { nanos: number; rest: string } | string {
  if (!rest.startsWith(".")) return { nanos: 0, rest };
  const tail = rest.slice(1);
  const digitCount = /^[0-9]*/.exec(tail)![0].length;
  if (digitCount === 0) return "a decimal point must be followed by at least one digit";
  const nanos = Number(tail.slice(0, Math.min(digitCount, 9)).padEnd(9, "0"));
  return { nanos, rest: tail.slice(digitCount) };
}

function parseOffset(rest: string): number | string {
  if (rest === "Z" || rest === "z") return 0;
  if (rest.length !== 6 || rest[3] !== ":") return OFFSET;
  const sign = rest[0] === "+" ? 1 : rest[0] === "-" ? -1 : 0;
  if (sign === 0) return OFFSET;
  const hours = digits(rest.slice(1, 3));
  const minutes = digits(rest.slice(4, 6));
  if (hours === undefined || minutes === undefined) return OFFSET;
  if (hours > 23) return "offset hour is out of range";
  if (minutes > 59) return "offset minute is out of range";
  return sign * (hours * 3_600 + minutes * 60);
}

function isLeapYear(year: number): boolean {
  return year % 4 === 0 && (year % 100 !== 0 || year % 400 === 0);
}

function daysInMonth(year: number, month: number): number {
  switch (month) {
    case 1: case 3: case 5: case 7: case 8: case 10: case 12:
      return 31;
    case 4: case 6: case 9: case 11:
      return 30;
    case 2:
      return isLeapYear(year) ? 29 : 28;
    default:
      return 0;
  }
}

/** Days since 1970-01-01 for a proleptic Gregorian date (Howard Hinnant's algorithm). */
function daysFromCivil(yearIn: number, month: number, day: number): bigint {
  const year = BigInt(month <= 2 ? yearIn - 1 : yearIn);
  const era = (year >= 0n ? year : year - 399n) / 400n;
  const yearOfEra = year - era * 400n;
  const shiftedMonth = BigInt(month > 2 ? month - 3 : month + 9);
  const dayOfYear = (153n * shiftedMonth + 2n) / 5n + BigInt(day) - 1n;
  const dayOfEra = yearOfEra * 365n + yearOfEra / 4n - yearOfEra / 100n + dayOfYear;
  return era * 146_097n + dayOfEra - 719_468n;
}
