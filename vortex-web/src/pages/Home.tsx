import { useEffect, useRef, useState } from 'react';
import { Link } from 'react-router-dom';
import { Kinetic } from '../components/Kinetic';
import { Pipeline, type PipelineCounts } from '../components/Pipeline';
import { LESSONS } from '../lessons/list';
import { BENCH, figure, GROUPS, unitLabel } from '../lib/bench';
import { n } from '../lib/format';
import { useReducedMotion, useTitle } from '../lib/hooks';
import { CHAPTERS } from '../world/chapters';
import type { WorldHandle } from '../world/World';

function webglAvailable(): boolean {
  try {
    const c = document.createElement('canvas');
    return !!(c.getContext('webgl2') ?? c.getContext('webgl'));
  } catch {
    return false;
  }
}

/** What the page's own simulator says about a stage right now. */
function fact(id: string, c: PipelineCounts | null): string | null {
  if (!c) return null;
  switch (id) {
    case 'gateway': return `${n(c.accepted)} orders accepted so far`;
    case 'hold': return `${n(c.holds)} holds open`;
    case 'log': return `log at offset ${n(c.offset)}`;
    case 'engine': return `${n(c.resting)} orders resting, ${n(c.trades)} trades`;
    case 'stream': return `${n(c.settlementEvents)} settlement events, ${n(c.diffs)} market-data messages`;
    case 'readers': return `${n(c.ledgerRows)} ledger rows written`;
    default: return null;
  }
}

declare global {
  interface Window { __vortexWorld?: WorldHandle }
}

export function Home() {
  useTitle('');
  const reduced = useReducedMotion();
  const [failed, setFailed] = useState(() => !webglAvailable());
  const [ready, setReady] = useState(false);
  const [chapter, setChapter] = useState(0);
  const [stats, setStats] = useState<PipelineCounts | null>(null);
  const [paused, setPaused] = useState(false);
  const world = useRef<WorldHandle | null>(null);
  const stage = useRef<HTMLDivElement>(null);
  const canvas = useRef<HTMLCanvasElement>(null);
  const sections = useRef<Array<HTMLElement | null>>([]);
  const live = ready && !failed;

  // The 3D world is its own chunk. The story below is complete without it.
  useEffect(() => {
    if (failed) return;
    let dead = false;
    let handle: WorldHandle | undefined;
    let timer = 0;
    // First let the page itself load and paint; the scene is an enhancement and its chunk is large.
    const start = () => { timer = window.setTimeout(load, 350); };
    const load = () => {
      import('../world/World')
        .then((m) => m.createWorld({
          canvas: canvas.current!, stage: stage.current!,
          sections: sections.current.filter((s): s is HTMLElement => s != null),
          reduced, onChapter: setChapter, onStats: setStats, onLost: () => setFailed(true),
        }))
        .then((h) => {
          if (dead) { h.dispose(); return; }
          handle = h;
          world.current = h;
          window.__vortexWorld = h;
          setReady(true);
        })
        .catch(() => { if (!dead) setFailed(true); });
    };
    if (document.readyState === 'complete') start();
    else window.addEventListener('load', start, { once: true });
    return () => {
      dead = true;
      window.removeEventListener('load', start);
      window.clearTimeout(timer);
      handle?.dispose();
      world.current = null;
      setPaused(false);
      delete window.__vortexWorld;
      setReady(false);
    };
  }, [failed, reduced]);

  // Without the world, the chapter in view still drives the diagram and the rail.
  useEffect(() => {
    if (!failed) return;
    const els = sections.current.filter((s): s is HTMLElement => s != null);
    const io = new IntersectionObserver((entries) => {
      for (const e of entries) if (e.isIntersecting) setChapter(els.indexOf(e.target as HTMLElement));
    }, { rootMargin: '-45% 0px -45% 0px' });
    els.forEach((el) => io.observe(el));
    return () => io.disconnect();
  }, [failed]);

  const go = (i: number) => {
    sections.current[i]?.scrollIntoView({ block: i === 0 ? 'start' : 'center', behavior: reduced ? 'auto' : 'smooth' });
  };

  const featured = GROUPS.map((g) => BENCH.results.find((r) => r.group === g.id)).filter((r) => r != null).slice(0, 6);
  const env = BENCH.environments[0];
  const cur = CHAPTERS[chapter] ?? CHAPTERS[0];

  return (
    <>
      <div className="story dark" data-live={live || undefined}>
        <div className="story__stage" ref={stage}>
          <div className="story__poster" aria-hidden={live || undefined}>
            <Pipeline vertical counts={null} active={cur.nodes} />
          </div>
          <canvas ref={canvas} className="story__canvas" aria-hidden="true" />
          <div className="story__scrim" aria-hidden="true" />
          <nav className="rail" aria-label="The order’s journey">
            <ol>
              {CHAPTERS.map((c, i) => (
                <li key={c.id}>
                  <button type="button" onClick={() => go(i)} aria-current={i === chapter ? 'step' : undefined}>
                    <span className="rail__dot" aria-hidden="true" />
                    <span className="rail__name">{c.nav}</span>
                  </button>
                </li>
              ))}
            </ol>
            <span className="rail__line" aria-hidden="true">
              <i style={{ transform: `scaleY(${chapter / (CHAPTERS.length - 1)})` }} />
            </span>
          </nav>
          {live && !reduced ? (
            <button type="button" className="story__pause" onClick={() => { world.current?.setAmbient(paused); setPaused(!paused); }}
              aria-label={paused ? 'Resume the simulator' : 'Pause the simulator'} title={paused ? 'Resume the simulator' : 'Pause the simulator'}>
              <svg viewBox="0 0 20 20" aria-hidden="true">
                {paused ? <path d="M6 4l10 6-10 6z" fill="currentColor" /> : <path d="M5 4h3.5v12H5zM11.5 4H15v12h-3.5z" fill="currentColor" />}
              </svg>
            </button>
          ) : null}
          <p className="story__status" role="status">
            {failed ? 'Showing the diagram: this browser has no WebGL.' : live ? '' : 'Building the 3D scene…'}
          </p>
        </div>

        <div className="story__track">
          {CHAPTERS.map((c, i) => {
            const f = fact(c.id, stats);
            const first = i === 0;
            const last = i === CHAPTERS.length - 1;
            return (
              <section key={c.id} className={`chapter${first ? ' chapter--hero' : ''}`} style={{ minHeight: `${Math.round(c.weight * 120)}svh` }}
                ref={(el) => { sections.current[i] = el; }} aria-labelledby={`ch-${c.id}`}>
                <div className="chapter__copy">
                  {c.label ? <p className="chapter__label"><span className="num">{i}</span> {c.label}</p> : null}
                  <Kinetic as={first ? 'h1' : 'h2'} id={`ch-${c.id}`} text={c.title} />
                  {c.body.map((p) => <p key={p}>{p}</p>)}
                  {f ? <p className="chapter__fact num"><span className="pulse" aria-hidden="true" />{f} <span className="muted">in this page’s simulator</span></p> : null}
                  {c.lessons.length ? (
                    <p className="chapter__links">
                      {c.lessons.map((l) => <Link key={l.slug} to={`/learn/${l.slug}`}>Lesson: {l.text}</Link>)}
                    </p>
                  ) : null}
                  {first || last ? (
                    <div className="row">
                      <Link className="btn btn--primary" to={`/learn/${LESSONS[0].slug}`}>Start the first lesson</Link>
                      <Link className="btn" to="/playground">Open the playground</Link>
                    </div>
                  ) : null}
                  {first ? <p className="chapter__cue" aria-hidden="true">Scroll to follow the order</p> : null}
                </div>
              </section>
            );
          })}
        </div>
      </div>

      <div className="wrap stack-lg home-rest">
        <section className="stack" aria-labelledby="res-h">
          <Kinetic id="res-h" text="Measured, not claimed" />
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
          <Kinetic id="les-h" text="Eight short lessons" />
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
    </>
  );
}
