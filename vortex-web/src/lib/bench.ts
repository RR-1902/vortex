// docs/benchmarks/results.json, read at build time. A glob (instead of a plain import) keeps the build
// working if the file is missing and avoids binding the code to the exact shape of one snapshot.

export interface BenchEnvironment {
  id: string; cpu?: string; ramGb?: number; os?: string; java?: string; docker?: string; date?: string; notes?: string;
}
export interface BenchResult {
  id: string; group: string; name: string; unit: string;
  value: number | null; min?: number | null; max?: number | null; runs?: number | null;
  environment?: string; test?: string; notes?: string; source?: string;
}
export interface BenchFile { environments: BenchEnvironment[]; results: BenchResult[] }

const files = import.meta.glob('../../../docs/benchmarks/results.json', { eager: true, import: 'default' }) as Record<string, unknown>;
const raw = Object.values(files)[0] as Partial<BenchFile> | undefined;

export const BENCH: BenchFile = {
  environments: Array.isArray(raw?.environments) ? raw!.environments! : [],
  results: Array.isArray(raw?.results) ? raw!.results!.filter((r) => r && typeof r.id === 'string') : [],
};

export const GROUPS: Array<{ id: string; title: string; blurb: string }> = [
  { id: 'e2e', title: 'End to end', blurb: 'The whole distributed pipeline against real Kafka, PostgreSQL and Redis.' },
  { id: 'gateway', title: 'Gateway', blurb: 'Time to accept an order, including the durable write to the order log.' },
  { id: 'matching', title: 'Matching engine', blurb: 'The order book alone and inside the Disruptor pipeline.' },
  { id: 'recovery', title: 'Crash recovery', blurb: 'Force-kill the engine, restore the snapshot, replay the log.' },
  { id: 'risk', title: 'Risk holds', blurb: 'Atomic fund holds in Redis under contention.' },
  { id: 'settlement', title: 'Settlement', blurb: 'The double-entry ledger in PostgreSQL.' },
  { id: 'marketdata', title: 'Market data', blurb: 'WebSocket fan-out to real TCP clients.' },
];

/** "5.05M", "4.5–5.2", "0" ... the measured figure as text, without its unit. */
export function figure(r: BenchResult): string {
  const f = (v: number) =>
    Math.abs(v) >= 1e6 ? `${+(v / 1e6).toFixed(2)}M` : v.toLocaleString('en-US', { maximumFractionDigits: v < 1 ? 3 : 1 });
  if (r.value != null) return f(r.value);
  if (r.min != null && r.max != null) return r.min === r.max ? f(r.min) : `${f(r.min)}–${f(r.max)}`;
  return 'not measured';
}

export function unitLabel(unit: string): string {
  return unit === 'ops/s' ? 'per second' : unit === 'count' ? '' : unit;
}
