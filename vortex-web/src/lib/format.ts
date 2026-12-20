const nf = new Intl.NumberFormat('en-US');

export function n(v: number | null | undefined): string {
  return v == null ? '–' : nf.format(v);
}

/** Formats a fixed-point integer (e.g. price 6712345 with scale 100 -> "67,123.45"). */
export function fixed(v: number, scale: number, maxDecimals?: number): string {
  const decimals = Math.max(0, Math.round(Math.log10(scale)));
  const shown = maxDecimals == null ? decimals : Math.min(decimals, maxDecimals);
  return (v / scale).toLocaleString('en-US', { minimumFractionDigits: Math.min(shown, 2), maximumFractionDigits: shown });
}

/** Parses a decimal string into a fixed-point integer; null if it is not a positive number. */
export function toFixedPoint(text: string, scale: number): number | null {
  const v = Number(text.replace(/,/g, '').trim());
  if (!Number.isFinite(v) || v <= 0) return null;
  const scaled = Math.round(v * scale);
  return Number.isSafeInteger(scaled) && scaled > 0 ? scaled : null;
}

export function compact(v: number): string {
  if (Math.abs(v) >= 1e6) return `${+(v / 1e6).toFixed(2)}M`;
  if (Math.abs(v) >= 1e4) return `${+(v / 1e3).toFixed(1)}k`;
  return nf.format(+v.toFixed(v < 10 ? 2 : 1));
}
