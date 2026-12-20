import { useState } from 'react';
import { Link } from 'react-router-dom';
import { Pipeline, type PipelineCounts } from '../components/Pipeline';
import { LESSONS } from '../lessons';
import { fundedExchange } from '../lib/accounts';
import { BENCH, figure, GROUPS, unitLabel } from '../lib/bench';
import { useInterval, useMediaQuery, useReducedMotion, useSim } from '../lib/hooks';
import { nextAction, perform } from '../sim/flow';
import { mulberry32 } from '../sim/rng';

function counts(ex: ReturnType<typeof fundedExchange>): PipelineCounts {
  return {
    accepted: ex.orders.size, holds: ex.risk.allHolds().length, offset: ex.log.length - 1,
    resting: ex.restingOrderCount(), trades: ex.trades.length, settlementEvents: ex.settlementStream.length,
    ledgerRows: ex.ledgerEntries.length, diffs: ex.marketDataStream.length,
  };
}

export function Home() {
  const reduced = useReducedMotion();
  const narrow = useMediaQuery('(max-width: 760px)');
  const [rng] = useState(() => mulberry32(19));
  // A real simulator runs behind the diagram, so the counters are the pipeline's own numbers.
  const { sim, touch } = useSim(() => {
    const ex = fundedExchange();
    const seed = mulberry32(7);
    for (let i = 0; i < 24; i++) perform(ex, nextAction(ex, seed, { accounts: [1, 2, 3, 4], mid: 100 }));
    ex.drain();
    return ex;
  });
  const [running, setRunning] = useState(true);
  const live = running && !reduced;
  useInterval(() => {
    if (document.hidden) return;
    perform(sim, nextAction(sim, rng, { accounts: [1, 2, 3, 4], mid: 100 }));
    sim.drain();
    touch();
  }, live ? 1500 : null);

  const featured = GROUPS.map((g) => BENCH.results.find((r) => r.group === g.id)).filter((r) => r != null).slice(0, 6);
  const env = BENCH.environments[0];

  return (
    <div className="stack-lg">
      <section className="hero">
        <h1>An exchange backend you can take apart</h1>
        <p className="lede">
          Vortex is an event-sourced order matching engine in Java 25. It matches orders by price and time, locks
          funds before it accepts an order, and settles every trade into a double-entry ledger exactly once. This site
          teaches how each part works, with a simulator that runs the same rules in your browser.
        </p>
        <div className="row">
          <Link className="btn btn--primary" to={`/learn/${LESSONS[0].slug}`}>Start the first lesson</Link>
          <Link className="btn" to="/playground">Open the playground</Link>
        </div>
      </section>

      <section className="stack" aria-labelledby="pipe-h">
        <div className="spread">
          <h2 id="pipe-h">What happens to one order</h2>
          {!reduced ? (
            <button type="button" className="btn btn--sm" onClick={() => setRunning((r) => !r)} aria-pressed={!running}>
              {running ? 'Pause the flow' : 'Resume the flow'}
            </button>
          ) : null}
        </div>
        <p className="lede">
          An order is checked and given an id, its funds are locked, and it is written to a log. Only then does the
          engine match it. Everything after the engine reads its output and can be rebuilt from it.
        </p>
        <div className="panel" style={{ padding: narrow ? '1rem 0.6rem' : '1.4rem' }}>
          <Pipeline vertical={narrow} animate={live} counts={counts(sim)} />
        </div>
        <p className="small muted">
          The numbers come from a simulator running random orders in this page. Select any box to open its lesson.
        </p>
      </section>

      <section className="stack" aria-labelledby="res-h">
        <h2 id="res-h">Measured, not claimed</h2>
        <p className="lede">
          Each figure below was produced by a test or benchmark in the repository
          {env ? <>, on {env.cpu ?? 'the machine described on the benchmarks page'}{env.date ? <> on {env.date}</> : null}</> : null}.
          A laptop is not a datacentre; the benchmarks page gives the method and the limits.
        </p>
        <div className="results">
          {featured.map((r) => (
            <div className="result" key={r.id}>
              <span className="result__v">{figure(r)} <small>{unitLabel(r.unit)}</small></span>
              <span>{r.name}</span>
              <span className="small muted"><code>{r.test}</code></span>
            </div>
          ))}
        </div>
        <p><Link to="/benchmarks">See every result and how it was measured</Link></p>
      </section>

      <section className="stack" aria-labelledby="les-h">
        <h2 id="les-h">Eight short lessons</h2>
        <ol className="lessons-list">
          {LESSONS.map((l) => (
            <li key={l.slug}>
              <Link to={`/learn/${l.slug}`}>
                <span><b>{l.title}</b><span>{l.blurb}</span></span>
              </Link>
            </li>
          ))}
        </ol>
      </section>
    </div>
  );
}
