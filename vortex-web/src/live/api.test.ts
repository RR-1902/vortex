import { describe, expect, it } from 'vitest';
import { parseJson } from './api';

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
});
