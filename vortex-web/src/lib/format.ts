const nf = new Intl.NumberFormat('en-US');

export function n(v: number | null | undefined): string {
  return v == null ? '–' : nf.format(v);
}

export function compact(v: number): string {
  if (Math.abs(v) >= 1e6) return `${+(v / 1e6).toFixed(2)}M`;
  if (Math.abs(v) >= 1e4) return `${+(v / 1e3).toFixed(1)}k`;
  return nf.format(+v.toFixed(v < 10 ? 2 : 1));
}
