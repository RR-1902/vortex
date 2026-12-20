import { Kinetic } from '../components/Kinetic';
import { BENCH, figure, GROUPS, unitLabel, type BenchResult } from '../lib/bench';
import { useTitle } from '../lib/hooks';

const UNIT_ORDER = ['ops/s', 'µs', 'ms', 's'];
const UNIT_TITLE: Record<string, string> = {
  'ops/s': 'Throughput, operations per second (longer is better)',
  'µs': 'Time in microseconds (shorter is better)',
  ms: 'Time in milliseconds (shorter is better)',
  s: 'Time in seconds (shorter is better)',
};

function niceMax(v: number): number {
  if (v <= 0) return 1;
  const pow = 10 ** Math.floor(Math.log10(v));
  for (const m of [1, 1.2, 1.5, 2, 2.5, 3, 4, 5, 6, 8, 10]) if (m * pow >= v) return m * pow;
  return 10 * pow;
}
const tickText = (v: number) => (v >= 1e6 ? `${+(v / 1e6).toFixed(2)}M` : v >= 1e4 ? `${+(v / 1e3).toFixed(1)}k` : `${+v.toPrecision(3)}`);
const hi = (r: BenchResult) => Math.max(r.value ?? 0, r.max ?? 0, r.min ?? 0);
const lo = (r: BenchResult) => Math.min(...[r.value, r.min, r.max].filter((x): x is number => x != null));

/**
 * Horizontal bars on one shared, zero-based, linear axis. A single measured value is a bar from zero;
 * a result known only as a range is drawn as the span from its minimum to its maximum.
 */
function Bars({ rows, unit }: { rows: BenchResult[]; unit: string }) {
  const max = niceMax(Math.max(...rows.map(hi)));
  const ticks = [0, 0.25, 0.5, 0.75, 1];
  const pct = (v: number) => `${(v / max) * 100}%`;
  return (
    <figure className="hbar">
      <figcaption>{UNIT_TITLE[unit] ?? unit}</figcaption>
      <div className="hbar__rows">
        {rows.map((r) => {
          const range = r.value == null && r.min != null && r.max != null;
          const tip = `${r.name}: ${figure(r)} ${unit}${r.runs ? `, ${r.runs} run${r.runs === 1 ? '' : 's'}` : ''}${r.test ? `, ${r.test}` : ''}`;
          return (
            <div className="hbar__row" key={r.id} title={tip}>
              <div className="hbar__label">{r.name}</div>
              <div className="hbar__track" role="img" aria-label={tip}>
                {ticks.map((t) => <i key={t} className="hbar__grid" style={{ left: `${t * 100}%` }} />)}
                {range ? (
                  <>
                    <i className="hbar__stem" style={{ width: pct(r.min!) }} />
                    <i className="hbar__range" style={{ left: pct(r.min!), width: `max(4px, ${((r.max! - r.min!) / max) * 100}%)` }} />
                  </>
                ) : <i className="hbar__fill" style={{ width: `max(3px, ${pct(r.value ?? 0)})` }} />}
              </div>
              <div className="hbar__val num">{figure(r)}{range ? <span className="muted"> range</span> : null}</div>
            </div>
          );
        })}
      </div>
      <div className="hbar__axis num" aria-hidden="true">
        {ticks.map((t) => <span key={t} style={{ left: `${t * 100}%` }}>{tickText(t * max)}</span>)}
      </div>
      <div className="legend">
        {rows.some((r) => r.value != null) ? <span><i style={{ background: 'var(--accent)' }} />one measured value</span> : null}
        {rows.some((r) => r.value == null) ? <span><i style={{ background: 'var(--accent)', opacity: 0.45 }} />lowest to highest across runs</span> : null}
        <span>Axis starts at zero.</span>
      </div>
    </figure>
  );
}

export function Benchmarks() {
  useTitle('Benchmarks');
  const { environments, results } = BENCH;
  const envById = new Map(environments.map((e) => [e.id, e]));
  const known = GROUPS.map((g) => g.id);
  const groups = [
    ...GROUPS.filter((g) => results.some((r) => r.group === g.id)),
    ...[...new Set(results.map((r) => r.group))].filter((g) => !known.includes(g)).map((g) => ({ id: g, title: g, blurb: '' })),
  ];

  if (results.length === 0) {
    return (
      <div className="stack">
        <h1 className="page-title">Benchmarks</h1>
        <p className="lede">No results were found in <code>docs/benchmarks/results.json</code> when this site was built.</p>
      </div>
    );
  }

  return (
    <div className="stack-lg">
      <header className="stack" style={{ gap: '0.6rem' }}>
        <Kinetic as="h1" className="page-title" text="Benchmarks" />
        <p className="lede">
          Every number here names the test that produced it and the machine it ran on, so you can rerun it and
          disagree. Where runs varied, the range is shown instead of the best run. These are laptop figures with client
          and server on the same machine: read them as "this works and roughly this fast", not as a capacity plan.
        </p>
      </header>

      <section className="stack" aria-labelledby="env-h">
        <h2 id="env-h">Where it was measured</h2>
        <div className="bench bench--2">
          {environments.map((e) => (
            <div key={e.id}>
              <table className="t">
                <caption className="sr-only">Environment {e.id}</caption>
                <tbody>
                  <tr><th scope="row">Environment</th><td><code>{e.id}</code></td></tr>
                  {e.date ? <tr><th scope="row">Date</th><td>{e.date}</td></tr> : null}
                  {e.cpu ? <tr><th scope="row">CPU</th><td>{e.cpu}</td></tr> : null}
                  {e.ramGb ? <tr><th scope="row">Memory</th><td>{e.ramGb} GB</td></tr> : null}
                  {e.os ? <tr><th scope="row">OS</th><td>{e.os}</td></tr> : null}
                  {e.java ? <tr><th scope="row">Java</th><td>{e.java}</td></tr> : null}
                  {e.docker ? <tr><th scope="row">Containers</th><td>{e.docker}</td></tr> : null}
                  {e.notes ? <tr><th scope="row">Notes</th><td>{e.notes}</td></tr> : null}
                </tbody>
              </table>
            </div>
          ))}
        </div>
      </section>

      {groups.map((g) => {
        const rows = results.filter((r) => r.group === g.id);
        const charts = UNIT_ORDER.map((unit) => {
          const same = rows.filter((r) => r.unit === unit && (r.value != null || (r.min != null && r.max != null)));
          if (same.length < 2) return null;
          const smallest = Math.min(...same.map(lo));
          // On a linear zero-based axis, values more than ~150x apart leave the small ones invisible.
          // Rather than switch to a log axis that hides the gap, such sets stay in the table only.
          const tooWide = smallest > 0 ? Math.max(...same.map(hi)) / smallest > 150 : false;
          return { unit, same, tooWide };
        }).filter((c) => c != null);
        return (
          <section className="stack" key={g.id} aria-labelledby={`g-${g.id}`}>
            <div className="stack" style={{ gap: '0.3rem' }}>
              <h2 id={`g-${g.id}`}>{g.title}</h2>
              {g.blurb ? <p className="muted">{g.blurb}</p> : null}
            </div>
            {charts.map((c) => (c.tooWide
              ? <p className="small muted" key={c.unit}>The {c.unit} results in this group span more than 150× from smallest to largest, so they are not drawn on one axis. The table has them.</p>
              : <Bars key={c.unit} rows={c.same} unit={c.unit} />))}
            <table className="t results-table">
              <caption className="sr-only">{g.title} results</caption>
              <thead><tr><th scope="col">What was measured</th><th scope="col" className="r">Result</th><th scope="col" className="r">Runs</th><th scope="col">Produced by</th><th scope="col">Environment and source</th></tr></thead>
              <tbody>
                {rows.map((r) => (
                  <tr key={r.id}>
                    <td>
                      {r.name}
                      {r.notes ? <div className="small muted">{r.notes}</div> : null}
                    </td>
                    <td className="r" data-label="Result"><span style={{ whiteSpace: 'nowrap' }}><b>{figure(r)}</b> {unitLabel(r.unit)}</span></td>
                    <td className="r" data-label="Runs"><span>{r.runs ?? '–'}</span></td>
                    <td data-label="Produced by"><span><code>{r.test || 'not recorded'}</code></span></td>
                    <td data-label="Environment">
                      <span>
                        <span className="small">{envById.get(r.environment ?? '')?.cpu ?? r.environment ?? 'not recorded'}</span>
                        {r.source ? <span className="small muted" style={{ display: 'block' }}>{r.source}</span> : null}
                      </span>
                    </td>
                  </tr>
                ))}
              </tbody>
            </table>
          </section>
        );
      })}

      <section className="stack" aria-labelledby="lim-h">
        <h2 id="lim-h">What these numbers do not show</h2>
        <ul className="prose">
          <li>Client and server shared one laptop, so they competed for the same cores. Latency on separate machines would differ in both directions: less contention, more network.</li>
          <li>Tail latencies (p99.9) on a laptop move a lot between sessions. Where that happened, the range across runs is reported.</li>
          <li>Settlement was measured from inside the Docker network. Through Docker Desktop's Windows port forwarder the same transaction took 63.6 ms instead of 5.1 ms, which says something about the forwarder and nothing about the ledger.</li>
          <li>Nothing here is a multi-node or failover test. Kafka ran as a single broker.</li>
        </ul>
      </section>
    </div>
  );
}
