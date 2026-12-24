import { describe, expect, it } from 'vitest';
import { balanceScale, formatScaled, isExact, isZero, parseScaled, parseScaledSafe, quoteScale, toBig } from './amounts';

const BTC = { baseAsset: 'BTC', quoteAsset: 'USD', priceScale: 100, qtyScale: 100_000_000 };
const VTX = { baseAsset: 'VTX', quoteAsset: 'USD', priceScale: 100, qtyScale: 1 };

describe('formatScaled', () => {
  it('formats prices and quantities at their own scale', () => {
    expect(formatScaled(6712345, 100)).toBe('67,123.45');
    expect(formatScaled(150_000_000, 100_000_000, 6)).toBe('1.50');
    expect(formatScaled(12_345_678, 100_000_000)).toBe('0.12345678');
    expect(formatScaled(5, 1)).toBe('5');
  });
  it('formats a quote balance with qtyScale 1', () => {
    // 100,000.00 USD held as price * quantity units with priceScale 100, qtyScale 1
    expect(formatScaled(10_000_000, quoteScale(VTX.priceScale, VTX.qtyScale), 8)).toBe('100,000.00');
  });
  it('formats a quote balance with qtyScale 100000000', () => {
    const scale = quoteScale(BTC.priceScale, BTC.qtyScale);
    expect(scale).toBe(10_000_000_000n);
    // 67,123.45 USD = 67123.45 * 1e10 raw units
    expect(formatScaled('671234500000000', scale, 8)).toBe('67,123.45');
    // the same raw number read with priceScale alone (the old behaviour) would be 100,000,000 times too big
    expect(formatScaled('671234500000000', 100, 8)).toBe('6,712,345,000,000.00');
  });
  it('is exact above 2^53', () => {
    // 9,007,199,254,740,993 is 2^53 + 1 and cannot be a JS number
    expect(formatScaled('9007199254740993', 1)).toBe('9,007,199,254,740,993');
    expect(formatScaled(9007199254740993n, 100)).toBe('90,071,992,547,409.93');
    expect(formatScaled('123456789012345678901234567890', 10_000_000_000n, 8)).toBe('12,345,678,901,234,567,890.12345678');
    // a million dollars at the BTC scales is 1e16 raw units, already past 2^53
    expect(formatScaled('10000000000000000', quoteScale(100, 100_000_000), 8)).toBe('1,000,000.00');
  });
  it('shows zero plainly', () => {
    expect(formatScaled(0, 100)).toBe('0.00');
    expect(formatScaled('0', 10_000_000_000n, 8)).toBe('0.00');
    expect(formatScaled(0, 1)).toBe('0');
    expect(isZero('0')).toBe(true);
    expect(isZero(0)).toBe(true);
    expect(isZero('10')).toBe(false);
  });
  it('keeps the sign of a negative value and never prints minus zero', () => {
    expect(formatScaled(-12345, 100)).toBe('-123.45');
    expect(formatScaled('-9007199254740993', 100)).toBe('-90,071,992,547,409.93');
    expect(formatScaled(-1, 10_000_000_000n, 2)).toBe('0.00');
  });
  it('cuts extra digits instead of rounding up', () => {
    expect(formatScaled(199_999_999, 100_000_000, 2)).toBe('1.99');
    expect(formatScaled(99, 100, 0)).toBe('0');
  });
  it('trims trailing zeros beyond the minimum', () => {
    expect(formatScaled(150_000_000, 100_000_000)).toBe('1.50');
    expect(formatScaled(100_000_000, 100_000_000, 8, 0)).toBe('1');
  });
  it('returns a dash for anything that is not an integer amount or a usable scale', () => {
    expect(formatScaled(null, 100)).toBe('–');
    expect(formatScaled(1.5, 100)).toBe('–');
    expect(formatScaled('abc', 100)).toBe('–');
    expect(formatScaled(100, 0)).toBe('–');
    expect(formatScaled(Number.NaN, 100)).toBe('–');
  });
  it('handles a scale that is not a power of ten', () => {
    expect(formatScaled(1, 8, 3)).toBe('0.125');
    expect(formatScaled(10, 4)).toBe('2.50');
  });
});

describe('scales', () => {
  it('picks quantity units for a base asset and price * quantity units for a quote asset', () => {
    expect(balanceScale('BTC', [BTC])).toBe(100_000_000n);
    expect(balanceScale('USD', [BTC])).toBe(10_000_000_000n);
    expect(balanceScale('USD', [VTX])).toBe(100n);
    expect(balanceScale('EUR', [BTC, VTX])).toBeNull();
  });
  it('prefers the market on screen when an asset is quoted in several', () => {
    expect(balanceScale('USD', [BTC, VTX], VTX)).toBe(100n);
    expect(balanceScale('USD', [BTC, VTX], BTC)).toBe(10_000_000_000n);
  });
  it('converts integers in any form and rejects the rest', () => {
    expect(toBig('  42 ')).toBe(42n);
    expect(toBig(42)).toBe(42n);
    expect(toBig(42n)).toBe(42n);
    expect(toBig('4.2')).toBeNull();
    expect(toBig(undefined)).toBeNull();
    expect(isExact(2 ** 53)).toBe(false);
    expect(isExact('9007199254740993')).toBe(true);
    expect(isExact(1000)).toBe(true);
  });
});

describe('parseScaled', () => {
  it('parses decimal text exactly', () => {
    expect(parseScaled('67123.45', 100)).toBe(6_712_345n);
    expect(parseScaled('0.1', 100_000_000)).toBe(10_000_000n);
    expect(parseScaled('0.00000001', 100_000_000)).toBe(1n);
    expect(parseScaled('1,000', 100)).toBe(100_000n);
    expect(parseScaled('.5', 100)).toBe(50n);
    expect(parseScaled('7', 1)).toBe(7n);
    // 0.1 + 0.2 style float error cannot happen: 0.29 * 100 is 28.999999999999996 in floating point
    expect(parseScaled('0.29', 100)).toBe(29n);
  });
  it('parses a spending cap in price * quantity units, beyond 2^53', () => {
    expect(parseScaled('1000000', quoteScale(100, 100_000_000))).toBe(10_000_000_000_000_000n);
    expect(parseScaledSafe('1000000', quoteScale(100, 100_000_000))).toBeNull();
    expect(parseScaledSafe('1000', quoteScale(100, 100_000_000))).toBe(10_000_000_000_000);
  });
  it('rejects zero, negatives, junk and more decimals than the market has', () => {
    for (const bad of ['0', '0.00', '-1', 'abc', '', '1e5', '1.2.3', ' ']) expect(parseScaled(bad, 100)).toBeNull();
    expect(parseScaled('1.234', 100)).toBeNull();
    expect(parseScaled('0.5', 1)).toBeNull();
    expect(parseScaled('1', 0)).toBeNull();
  });
  it('accepts commas only as thousands separators in the one unambiguous pattern', () => {
    expect(parseScaled('1,234', 100)).toBe(123_400n);
    expect(parseScaled('1,234,567.89', 100)).toBe(123_456_789n);
    expect(parseScaled('12,345.6', 100)).toBe(1_234_560n);
    expect(parseScaled('999,999', 1)).toBe(999_999n);
    expect(parseScaled(' 1,000 ', 1)).toBe(1_000n);
  });
  it('refuses a comma it would have to guess about instead of dropping it', () => {
    // "0,5" is one half in most of Europe. Dropping the comma made it 5: ten times the order.
    expect(parseScaled('0,5', 100)).toBeNull();
    for (const ambiguous of ['0,5', '1,5', '0,500', '01,234', '1,00', '1,2345', '12,34', '1234,567', ',5', '5,',
      '1,,000', '1,000,00', '1.000,50', '1,000.5,0', '1.5,000', ',', '1, 000']) {
      expect(parseScaled(ambiguous, 100), ambiguous).toBeNull();
      expect(parseScaledSafe(ambiguous, 100), ambiguous).toBeNull();
    }
  });
});
