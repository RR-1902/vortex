import { describe, expect, it } from 'vitest';
import { parseJson, quoteBigIntegers } from './api';

describe('parseJson', () => {
  it('keeps integers above 2^53 exact by delivering them as strings', () => {
    const rows = parseJson('[{"asset":"USD","available":9007199254740993,"locked":0}]') as
      { available: unknown; locked: unknown }[];
    expect(rows[0].available).toBe('9007199254740993');
    expect(rows[0].locked).toBe(0);
  });

  it('leaves ordinary numbers, including order ids, as numbers', () => {
    const o = parseJson('{"orderId":14382363871084,"price":123400}') as { orderId: unknown; price: unknown };
    expect(o.orderId).toBe(14382363871084);
    expect(o.price).toBe(123400);
  });

  it('handles negative values, arrays and the last element of an object', () => {
    expect(parseJson('[-12345678901234567890,1]')).toEqual(['-12345678901234567890', 1]);
    expect(parseJson('{"a":12345678901234567}')).toEqual({ a: '12345678901234567' });
  });

  it('does not corrupt a long digit run that sits inside a string value', () => {
    const o = parseJson('{"message":"id: 12345678901234567, retry"}') as { message: string };
    expect(o.message).toBe('id: 12345678901234567, retry');
  });

  it('still throws on text that is not JSON', () => {
    expect(() => parseJson('<html>')).toThrow();
  });

  it('never touches digit runs inside strings, whatever surrounds them', () => {
    // Each of these made the old regex quote digits inside a string: the result was either a broken
    // document (then silently parsed WITHOUT protection, rounding every real amount in it) or a changed string.
    const tricky = '{"note":"ids: [12345678901234567, 99999999999999999]","available":9007199254740993}';
    expect(parseJson(tricky)).toEqual({ note: 'ids: [12345678901234567, 99999999999999999]', available: '9007199254740993' });

    const keyLooksLikeValue = '{"a,12345678901234567,":1,"b":12345678901234567}';
    expect(parseJson(keyLooksLikeValue)).toEqual({ 'a,12345678901234567,': 1, b: '12345678901234567' });
  });

  it('handles escaped quotes and backslashes inside strings', () => {
    const text = '{"m":"say \\"x\\", then :12345678901234567,","n":"ends with a backslash \\\\","v":[12345678901234567]}';
    expect(parseJson(text)).toEqual({
      m: 'say "x", then :12345678901234567,', n: 'ends with a backslash \\', v: ['12345678901234567'],
    });
  });

  it('handles nested structures, whitespace and every position a value can stand in', () => {
    const text = `{ "a" : [ 1 , [ 12345678901234567 , { "b" : -98765432109876543 } ] ] ,
      "c" : { "d" : { "e" : 11111111111111111 } }, "f":12345678901234567 }`;
    expect(parseJson(text)).toEqual({
      a: [1, ['12345678901234567', { b: '-98765432109876543' }]],
      c: { d: { e: '11111111111111111' } },
      f: '12345678901234567',
    });
    expect(parseJson('12345678901234567')).toBe('12345678901234567');
    expect(parseJson(' 123 ')).toBe(123);
  });

  it('leaves fractions and exponents as numbers and short integers untouched', () => {
    expect(parseJson('[1.2345678901234567890, 1e21, 12345678901234567e2, 123456789012345, -5]'))
      .toEqual([1.2345678901234567890, 1e21, 12345678901234567e2, 123456789012345, -5]);
    expect(quoteBigIntegers('{"a":1,"b":"12345678901234567"}')).toBe('{"a":1,"b":"12345678901234567"}');
  });

  it('never turns an invalid document into a valid one', () => {
    expect(() => parseJson('{12345678901234567:1}')).toThrow(); // quoting the "key" would make this parse
    expect(() => parseJson('[12345678901234567')).toThrow();
    expect(() => parseJson('{"a":"unterminated 12345678901234567')).toThrow();
    expect(() => parseJson('')).toThrow();
  });
});
