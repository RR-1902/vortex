// Formatting and parsing of the live API's fixed-point integers.
//
// Units, from GET /v1/symbols (priceScale, qtyScale):
//   a price                      is in 1 / priceScale
//   a quantity, a BASE balance   is in 1 / qtyScale
//   a QUOTE balance, a hold, a MARKET BUY spending cap
//                                is in 1 / (priceScale * qtyScale), because the engine holds and settles
//                                the raw product price * quantity
//
// Balances can exceed 2^53, so nothing here does arithmetic on a JS number: values are taken as an integer
// in number, bigint or decimal-string form and handled as BigInt.

export type Amount = number | bigint | string;

/** The value as a BigInt, or null if it is not an integer (NaN, a fraction, junk text). */
export function toBig(v: Amount | null | undefined): bigint | null {
  if (typeof v === 'bigint') return v;
  if (typeof v === 'number') return Number.isInteger(v) ? BigInt(v) : null;
  if (typeof v === 'string' && /^[+-]?\d+$/.test(v.trim())) return BigInt(v.trim());
  return null;
}

/** False for a number that JSON parsing may already have rounded (beyond 2^53). */
export function isExact(v: Amount): boolean {
  return typeof v !== 'number' || Number.isSafeInteger(v);
}

export const isZero = (v: Amount | null | undefined): boolean => toBig(v) === 0n;

/** How many raw units of quote currency make one whole unit: priceScale * qtyScale. */
export function quoteScale(priceScale: Amount, qtyScale: Amount): bigint {
  const p = toBig(priceScale);
  const q = toBig(qtyScale);
  return p != null && q != null && p > 0n && q > 0n ? p * q : 1n;
}

interface AssetScales { baseAsset: string; quoteAsset: string; priceScale: number; qtyScale: number }

/**
 * The scale of a balance in `asset`. A base asset counts in quantity units; a quote asset counts in
 * price * quantity units. Null when no known market trades the asset, so the caller can show the raw integer.
 */
export function balanceScale(asset: string, symbols: readonly AssetScales[], prefer?: AssetScales | null): bigint | null {
  const order = prefer ? [prefer, ...symbols] : symbols;
  for (const s of order) if (s.baseAsset === asset) return toBig(s.qtyScale);
  for (const s of order) if (s.quoteAsset === asset) return quoteScale(s.priceScale, s.qtyScale);
  return null;
}

const group = (digits: string): string => digits.replace(/\B(?=(\d{3})+(?!\d))/g, ',');

/**
 * A fixed-point integer as decimal text: formatScaled(6712345, 100) = "67,123.45".
 * At most `maxDecimals` fraction digits are shown (default: as many as the scale has, capped at 8), and at
 * least `minDecimals` (default 2, or fewer if the scale has fewer). Extra digits are cut, never rounded up:
 * a balance must not read as more than it is. A negative value keeps its sign.
 */
export function formatScaled(value: Amount | null | undefined, scale: Amount, maxDecimals?: number, minDecimals = 2): string {
  const v = toBig(value);
  const s = toBig(scale);
  if (v == null || s == null || s <= 0n) return '–';
  const neg = v < 0n;
  const abs = neg ? -v : v;
  const whole = abs / s;
  let rem = abs % s;
  // digits the scale can express: 2 for 100, 8 for 100000000; for a scale that is not a power of ten, up to 8
  let natural = 0;
  let p = 1n;
  for (; p < s && natural < 30; p *= 10n) natural += 1;
  if (p !== s) natural = 8;
  const shown = Math.max(0, Math.min(maxDecimals ?? Math.min(natural, 8), natural));
  let frac = '';
  for (let i = 0; i < shown; i++) {
    rem *= 10n;
    frac += (rem / s).toString();
    rem %= s;
  }
  const keep = Math.min(minDecimals, shown);
  frac = frac.slice(0, keep) + frac.slice(keep).replace(/0+$/, '');
  const text = group(whole.toString()) + (frac ? `.${frac}` : '');
  // "-0.00" would be noise: only show the sign when something non-zero is left
  return neg && /[1-9]/.test(text) ? `-${text}` : text;
}

/**
 * Plain digits ("1234", "1234.5", ".5"), or digits grouped by commas in the one unambiguous way: a first group
 * of one to three digits that does not start with 0, then groups of exactly three ("1,234,567.89").
 */
const DECIMAL_TEXT = /^(?:(\d*)|([1-9]\d{0,2}(?:,\d{3})+))(?:\.(\d*))?$/;

/**
 * Decimal text to a fixed-point integer, exactly (no floating point): parseScaled("0.1", 100000000) = 10000000n.
 * Null unless the text is a positive decimal number that the scale can express without losing digits.
 *
 * A comma is accepted only as a thousands separator in the pattern above. Anything else with a comma is
 * refused rather than guessed at: "0,5" is a half to much of the world, and stripping the comma would turn it
 * into 5 (ten times the order the person typed). The same goes for "1,00", "1,2345", "01,234" and ",5".
 */
export function parseScaled(text: string, scale: Amount): bigint | null {
  const s = toBig(scale);
  const m = DECIMAL_TEXT.exec(text.trim());
  if (s == null || s <= 0n || !m) return null;
  const whole = m[2] != null ? m[2].replace(/,/g, '') : (m[1] ?? '');
  const fracDigits = m[3] ?? '';
  if (whole === '' && fracDigits === '') return null;
  const numerator = BigInt((whole || '0') + fracDigits) * s;
  const denominator = 10n ** BigInt(fracDigits.length);
  if (numerator % denominator !== 0n) return null; // more decimals than the market supports
  const out = numerator / denominator;
  return out > 0n ? out : null;
}

/** parseScaled for a request body, which carries JSON numbers: null if the result would not be exact. */
export function parseScaledSafe(text: string, scale: Amount): number | null {
  const v = parseScaled(text, scale);
  return v != null && v <= BigInt(Number.MAX_SAFE_INTEGER) ? Number(v) : null;
}
