import { EventValidationError } from '@relaybus/core';

/**
 * JSON text PostgreSQL refuses in `jsonb`: a NUL or a lone UTF-16 surrogate. JSON.stringify writes both
 * as escapes (a valid pair is written as the character itself). The lookbehind and the pair group skip
 * escaped backslashes (`\\u0000` is text).
 */
const UNSTORABLE_ESCAPE = String.raw`(?<!\\)((?:\\\\)*)\\u(?:0000|d[89a-f][0-9a-f]{2})`;
const UNSTORABLE = new RegExp(UNSTORABLE_ESCAPE, 'i');
const EVERY_UNSTORABLE = new RegExp(UNSTORABLE_ESCAPE, 'gi');

/**
 * `value` as JSON for a diagnostic column, with U+FFFD for what PostgreSQL refuses: an error message
 * must never keep the failure it describes from being recorded.
 */
export function toStorableJson(value: unknown): string {
  return JSON.stringify(value).replace(EVERY_UNSTORABLE, String.raw`$1\ufffd`);
}

/**
 * The event rows as JSON for the publishing statement. Rejects text PostgreSQL would refuse, naming the
 * field. The text never changes, so the error is not retryable: a transport dead-letters such a message
 * instead of redelivering it for ever.
 */
export function toEventRowsJson(rows: readonly object[]): string {
  const json = JSON.stringify(rows);
  const field = UNSTORABLE.test(json) ? unstorableField(json) : undefined;
  if (field === undefined) {
    return json;
  }
  throw new EventValidationError(
    `The event ${field} contains a NUL character or a lone UTF-16 surrogate`,
    [
      {
        message:
          'PostgreSQL cannot store this text. Remove it or encode it first (for example with String.prototype.toWellFormed)',
        path: [field],
      },
    ],
  );
}

/**
 * The event field with such text, read from the JSON itself: a `toJSON` of the application may answer
 * differently when asked again. None when the escapes are valid pairs, which only `JSON.rawJSON` writes.
 */
function unstorableField(json: string): string | undefined {
  const [column] =
    (JSON.parse(json) as object[])
      .flatMap((row) => Object.entries(row))
      .find(([, value]) => UNSTORABLE.test(JSON.stringify([value]))) ?? [];
  return column?.replace('_id', 'Id');
}
