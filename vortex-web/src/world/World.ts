// The Home scroll world: one persistent three.js scene of the Vortex pipeline, and a camera that native
// scroll moves through it. Loaded as its own chunk; nothing here runs until Home asks for it.
//
// Every object stands for something in the system:
//   ticket            the one order being followed (stub = its owner, amber frame = its funds hold)
//   three frames      the gateway's checks: authenticate, assign the order id, record the Idempotency-Key
//   amber slabs       open holds in the risk store, stacked per account
//   row of cells      the order log, newest offset on the right
//   terraced blocks   the engine's book (see book3d.ts), driven by the real simulator
//   two token rows    the settlement stream (holds, trades, order events) and the market-data topics
//   debit/credit pile ledger rows; arc back to the vault = risk sync; fan of points = feed subscribers
//   small moving dots commands and events in flight

import {
  ACESFilmicToneMapping, BoxGeometry, BufferGeometry, CanvasTexture, CatmullRomCurve3, Color, DirectionalLight,
  DynamicDrawUsage, Float32BufferAttribute, FogExp2, Group, HalfFloatType, HemisphereLight, IcosahedronGeometry,
  InstancedMesh, LineBasicMaterial, LineSegments, Mesh, MeshBasicMaterial, MeshStandardMaterial, Object3D,
  PerspectiveCamera, PlaneGeometry, PointLight, Scene, SRGBColorSpace, TubeGeometry, Vector2, Vector3, WebGLRenderer,
  WebGLRenderTarget, type Material,
} from 'three';
import { BokehPass } from 'three/addons/postprocessing/BokehPass.js';
import { EffectComposer } from 'three/addons/postprocessing/EffectComposer.js';
import { FXAAPass } from 'three/addons/postprocessing/FXAAPass.js';
import { OutputPass } from 'three/addons/postprocessing/OutputPass.js';
import { RenderPass } from 'three/addons/postprocessing/RenderPass.js';
import { ShaderPass } from 'three/addons/postprocessing/ShaderPass.js';
import { UnrealBloomPass } from 'three/addons/postprocessing/UnrealBloomPass.js';
import type { PipelineCounts } from '../components/Pipeline';
import { fundedExchange } from '../lib/accounts';
import type { Exchange } from '../sim/exchange';
import { nextAction, perform } from '../sim/flow';
import { mulberry32 } from '../sim/rng';
import { Book3D, PALETTE } from './book3d';
import { CHAPTERS, ORDER_TRACK, X, Z } from './chapters';
import { activeChapter, anchorsFor, clamp, damp, lerp, progressAt, segment, smoothstep, track } from './conductor';
import { LEVELS, QualityGovernor } from './quality';

export interface WorldOptions {
  canvas: HTMLCanvasElement;
  /** The sticky element the canvas fills. */
  stage: HTMLElement;
  /** One element per chapter, in order. */
  sections: HTMLElement[];
  reduced: boolean;
  onChapter: (index: number) => void;
  onStats: (c: PipelineCounts) => void;
  onLost: () => void;
}

export interface WorldDebug {
  level: number; avgMs: number; calls: number; triangles: number; dpr: number; frames: number;
  /** True once the scene fell back to drawing only on change. */
  eco: boolean;
  /** Mean main-thread time spent inside one frame callback, ms. */
  cpuMs: number;
  /** Frame intervals (ms) recorded since the last call. */
  takeFrames: () => number[];
}

export interface WorldHandle {
  dispose: () => void;
  debug: () => WorldDebug;
  /** Stop or resume everything that moves by itself (the simulator and the events in flight). Scroll still works. */
  setAmbient: (on: boolean) => void;
  /** Pin a quality level and stop adapting (for measuring); null hands control back to the governor. */
  force: (level: number | null) => void;
}

const HERO_ACCOUNT = 1;
const LOG_CELLS = 22;
const TOKENS = 22;
const LEDGER_ROWS = 36;
const SUBSCRIBERS = 26;

const GradeShader = {
  uniforms: {
    tDiffuse: { value: null }, tint: { value: new Vector3(1, 1, 1) }, vignette: { value: 0.55 },
    grain: { value: 0.012 }, time: { value: 0 },
  },
  vertexShader: /* glsl */ `varying vec2 vUv; void main() { vUv = uv; gl_Position = projectionMatrix * modelViewMatrix * vec4(position, 1.0); }`,
  fragmentShader: /* glsl */ `
    uniform sampler2D tDiffuse; uniform vec3 tint; uniform float vignette; uniform float grain; uniform float time;
    varying vec2 vUv;
    void main() {
      vec4 c = texture2D(tDiffuse, vUv);
      c.rgb *= tint;
      float d = distance(vUv, vec2(0.5));
      c.rgb *= mix(1.0, smoothstep(0.92, 0.3, d), vignette);
      float n = fract(sin(dot(vUv * vec2(1733.0, 977.0) + time, vec2(12.9898, 78.233))) * 43758.5453);
      c.rgb += (n - 0.5) * grain;
      gl_FragColor = c;
    }`,
};

/** A polyline that can be sampled by distance without allocating. */
class Path {
  private readonly cum: number[] = [0];
  readonly length: number;
  constructor(private readonly pts: Vector3[]) {
    for (let i = 1; i < pts.length; i++) this.cum.push(this.cum[i - 1] + pts[i].distanceTo(pts[i - 1]));
    this.length = this.cum[this.cum.length - 1];
  }
  at(u: number, out: Vector3): Vector3 {
    const d = clamp(u, 0, 1) * this.length;
    let i = 1;
    while (i < this.cum.length - 1 && this.cum[i] < d) i++;
    const span = this.cum[i] - this.cum[i - 1] || 1;
    return out.lerpVectors(this.pts[i - 1], this.pts[i], (d - this.cum[i - 1]) / span);
  }
}

const v = (x: number, y: number, z: number) => new Vector3(x, y, z);
/** Give the main thread back for a moment. */
const breathe = () => new Promise<void>((r) => setTimeout(r, 0));

function counts(ex: Exchange): PipelineCounts {
  return {
    accepted: ex.orders.size, holds: ex.risk.allHolds().length, offset: ex.log.length - 1,
    resting: ex.restingOrderCount(), trades: ex.trades.length, settlementEvents: ex.settlementStream.length,
    ledgerRows: ex.ledgerEntries.length, diffs: ex.marketDataStream.length,
  };
}

export async function createWorld(o: WorldOptions): Promise<WorldHandle> {
  const { canvas, stage, reduced } = o;
  const coarse = window.matchMedia('(pointer: coarse)').matches;

  const renderer = new WebGLRenderer({ canvas, antialias: false, powerPreference: 'high-performance', alpha: false });
  renderer.toneMapping = ACESFilmicToneMapping;
  renderer.outputColorSpace = SRGBColorSpace;

  const scene = new Scene();
  const bg = new Color(CHAPTERS[0].world.bg);
  scene.background = bg;
  const fog = new FogExp2(bg.getHex(), CHAPTERS[0].world.fog);
  scene.fog = fog;
  const camera = new PerspectiveCamera(40, 1, 0.5, 420);

  // ---- materials (a small fixed family) ----
  const disposables: Array<{ dispose: () => void }> = [];
  const keep = <T extends { dispose: () => void }>(x: T): T => { disposables.push(x); return x; };
  const mStruct = keep(new MeshStandardMaterial({ color: PALETTE.struct, roughness: 0.55, metalness: 0.35 }));
  const mFloor = keep(new MeshStandardMaterial({ color: PALETTE.floor, roughness: 0.55, metalness: 0.6 }));
  const mRail = keep(new MeshStandardMaterial({ color: 0x232b52, roughness: 0.5, metalness: 0.4, emissive: PALETTE.accent, emissiveIntensity: 0.12 }));
  const lit = (color: number, intensity: number) =>
    keep(new MeshStandardMaterial({ color, emissive: color, emissiveIntensity: intensity, roughness: 0.4, metalness: 0.1 }));
  const unit = keep(new BoxGeometry(1, 1, 1));
  const box = (w: number, h: number, d: number, mat: Material, x: number, y: number, z: number, parent: Object3D = scene): Mesh => {
    const m = new Mesh(unit, mat);
    m.scale.set(w, h, d);
    m.position.set(x, y, z);
    parent.add(m);
    return m;
  };
  const instanced = (geo: BufferGeometry, mat: Material, n: number): InstancedMesh => {
    const m = new InstancedMesh(geo, mat, n);
    m.instanceMatrix.setUsage(DynamicDrawUsage);
    m.frustumCulled = false;
    m.setColorAt(0, new Color(0xffffff));
    scene.add(m);
    return m;
  };
  const dummy = new Object3D();
  const col = new Color();
  const tmpColor = new Color();
  const tmp = new Vector3();
  const tmp2 = new Vector3();

  // ---- ground and rails ----
  const floor = new Mesh(keep(new PlaneGeometry(520, 260)), mFloor);
  floor.rotation.x = -Math.PI / 2;
  floor.position.set(49, 0, 0);
  scene.add(floor);
  const rail = (a: Vector3, b: Vector3) => {
    const m = new Mesh(unit, mRail);
    m.position.copy(a).add(b).multiplyScalar(0.5);
    m.position.y = 0.03;
    m.scale.set(a.distanceTo(b), 0.06, 0.22);
    m.rotation.y = -Math.atan2(b.z - a.z, b.x - a.x);
    scene.add(m);
  };
  const logStart = X.log - 7;
  const logEnd = logStart + (LOG_CELLS - 1) * 0.75;
  const bookFront = X.engine - 6.6;
  const bookBack = X.engine + 7.4;
  const tokStart = X.stream - 8;
  const tokEnd = tokStart + (TOKENS - 1) * 0.78;
  rail(v(X.client, 0, 0), v(logStart - 0.6, 0, 0));
  rail(v(logEnd + 0.6, 0, 0), v(bookFront - 0.6, 0, 0));
  rail(v(bookBack, 0, 0), v(tokStart - 0.5, 0, Z.settlement));
  rail(v(bookBack, 0, 0), v(tokStart - 0.5, 0, Z.marketData));
  rail(v(tokEnd + 0.5, 0, Z.settlement), v(X.sinks, 0, Z.ledger));
  rail(v(tokEnd + 0.5, 0, Z.settlement), v(X.sinks, 0, Z.riskSync));
  rail(v(tokEnd + 0.5, 0, Z.marketData), v(X.sinks, 0, Z.feed));

  // ---- client ----
  box(3.0, 0.5, 2.6, mStruct, X.client - 0.9, 0.25, 0);
  const screen = box(0.1, 1.7, 2.4, lit(PALETTE.accent, 0.9), X.client - 1.9, 1.4, 0);
  screen.rotation.z = 0.2;

  // ---- gateway: three checks the order passes through ----
  const gates: Array<{ x: number; mat: MeshStandardMaterial }> = [];
  [-1.4, 0, 1.4].forEach((dx) => {
    const mat = lit(PALETTE.accent, 0.3);
    const x = X.gateway + dx;
    box(0.1, 0.1, 2.9, mat, x, 2.7, 0);
    box(0.1, 0.1, 2.9, mat, x, 0.1, 0);
    box(0.1, 2.7, 0.1, mat, x, 1.4, -1.4);
    box(0.1, 2.7, 0.1, mat, x, 1.4, 1.4);
    gates.push({ x, mat });
  });

  // ---- risk store: one pedestal per account, one amber slab per open hold ----
  const pedestalX = (acct: number) => X.risk - 1.9 + (acct - 1) * 1.28;
  const vaultZ = -2.6;
  for (let a = 1; a <= 4; a++) {
    box(0.98, 0.5, 0.98, mStruct, pedestalX(a), 0.25, vaultZ);
    box(0.98, 0.07, 0.07, lit(PALETTE.acct[a], 1.2), pedestalX(a), 0.5, vaultZ + 0.5);
  }
  const mHold = lit(PALETTE.hold, 1.25);
  const holdSlabs = instanced(unit, mHold, 48);
  const heroHold = box(0.84, 0.15, 0.84, mHold, 0, 0, 0);

  // ---- order log ----
  const logCells = instanced(unit, keep(new MeshBasicMaterial()), LOG_CELLS);
  box(logEnd - logStart + 1.4, 0.08, 1.3, mStruct, (logStart + logEnd) / 2, 0.05, 0);
  const HERO_CELL = LOG_CELLS - 6;

  await breathe();
  // ---- matching engine ----
  box(16.5, 0.16, 18, mStruct, X.engine + 0.4, 0.02, 0);
  box(14, 0.03, 0.1, lit(PALETTE.ink, 0.45), X.engine + 0.4, 0.13, 0);
  await document.fonts.ready;
  const css = getComputedStyle(document.documentElement);
  const display = css.getPropertyValue('--display').trim() || 'system-ui, sans-serif';
  const body = css.getPropertyValue('--body').trim() || 'system-ui, sans-serif';
  const book = new Book3D({ font: `600 44px ${body}` });
  book.group.position.set(X.engine, 0.1, 0);
  scene.add(book.group);

  // ---- settlement stream and market-data topics ----
  const mTok = keep(new MeshBasicMaterial());
  const settleTokens = instanced(unit, mTok, TOKENS);
  const mdTokens = instanced(unit, mTok, TOKENS);
  box(tokEnd - tokStart + 1.4, 0.08, 1.1, mStruct, (tokStart + tokEnd) / 2, 0.05, Z.settlement);
  box(tokEnd - tokStart + 1.4, 0.08, 1.1, mStruct, (tokStart + tokEnd) / 2, 0.05, Z.marketData);

  // ---- ledger, risk sync, market data ----
  box(3.6, 0.3, 3.2, mStruct, X.sinks, 0.15, Z.ledger);
  const ledgerRows = instanced(unit, keep(new MeshBasicMaterial()), LEDGER_ROWS);
  box(1.7, 1.1, 1.7, mStruct, X.sinks, 0.55, Z.riskSync);
  box(1.74, 0.08, 1.74, mHold, X.sinks, 1.12, Z.riskSync);
  const arc = new CatmullRomCurve3([
    v(X.sinks, 1.2, Z.riskSync), v(82, 8.5, -9.5), v(52, 10.5, -11), v(30, 6, -6), v(pedestalX(2.5), 1.4, vaultZ),
  ]);
  scene.add(new Mesh(keep(new TubeGeometry(arc, 96, 0.035, 5)), keep(new MeshBasicMaterial({ color: new Color(PALETTE.hold).multiplyScalar(0.5) }))));
  box(1.7, 1.5, 1.7, mStruct, X.sinks, 0.75, Z.feed);
  box(1.74, 0.08, 1.74, lit(PALETTE.bid, 1.2), X.sinks, 1.52, Z.feed);
  const subs: Vector3[] = [];
  const linePts: number[] = [];
  for (let i = 0; i < SUBSCRIBERS; i++) {
    const a = (-70 + (140 * i) / (SUBSCRIBERS - 1)) * (Math.PI / 180);
    const r = 7 + (i % 3) * 1.3;
    const p = v(X.sinks + Math.cos(a) * r, 0.5 + ((i * 7) % 5) * 0.5, Z.feed + Math.sin(a) * r);
    subs.push(p);
    linePts.push(X.sinks, 1.5, Z.feed, p.x, p.y, p.z);
  }
  const fanGeo = keep(new BufferGeometry());
  fanGeo.setAttribute('position', new Float32BufferAttribute(linePts, 3));
  scene.add(new LineSegments(fanGeo, keep(new LineBasicMaterial({ color: new Color(PALETTE.bid).multiplyScalar(0.28) }))));
  const subDots = instanced(keep(new IcosahedronGeometry(0.16, 1)), keep(new MeshBasicMaterial({ color: PALETTE.ink })), SUBSCRIBERS);
  subs.forEach((p, i) => {
    dummy.position.copy(p);
    dummy.scale.setScalar(1);
    dummy.updateMatrix();
    subDots.setMatrixAt(i, dummy.matrix);
    subDots.setColorAt(i, col.set(0xffffff));
  });
  subDots.count = SUBSCRIBERS;

  await breathe();
  // ---- station names, drawn with the page's own fonts ----
  const labels: Mesh[] = [];
  const label = (title: string, sub: string, x: number, y: number, z: number, w = 5.2) => {
    const c = document.createElement('canvas');
    c.width = 640;
    c.height = 176;
    w *= 0.72;
    const ctx = c.getContext('2d')!;
    ctx.fillStyle = '#eef0fa';
    ctx.font = `700 64px ${display}`;
    ctx.fillText(title, 8, 78);
    ctx.fillStyle = '#a6aed0';
    ctx.font = `400 36px ${body}`;
    ctx.fillText(sub, 10, 138);
    const tex = keep(new CanvasTexture(c));
    tex.colorSpace = SRGBColorSpace;
    tex.anisotropy = 4;
    const m = new Mesh(keep(new PlaneGeometry(w, (w * 176) / 640)), keep(new MeshBasicMaterial({ map: tex, transparent: true, opacity: 0.9, depthWrite: false, toneMapped: false })));
    m.position.set(x + w / 2 - 0.6, y, z);
    scene.add(m);
    labels.push(m);
  };
  label('Client', 'REST or gRPC', X.client - 1.6, 3.1, 0, 4.2);
  label('API gateway', 'auth, order id, retries', X.gateway - 1.4, 4.0, 0);
  label('Risk hold', 'Redis: lock the funds', X.risk - 2, 4.3, vaultZ);
  label('Order log', 'Kafka orders.inbound', logStart, 2.4, -0.8);
  label('Matching engine', 'one thread owns the book', X.engine - 6.5, 5.4, -8.5, 6.4);
  label('Settlement stream', 'holds, trades, order events', tokStart, 2.3, Z.settlement - 0.8, 5.6);
  label('Market-data topics', 'book diffs, trades', tokStart, 2.3, Z.marketData - 0.8, 5.6);
  label('Ledger', 'PostgreSQL double entry', X.sinks - 1.6, 5.6, Z.ledger, 4.8);
  label('Risk sync', 'spends and frees holds', X.sinks + 1.6, 2.4, Z.riskSync, 4.4);
  label('Market data', 'WebSocket L2 feed', X.sinks - 1.6, 3.4, Z.feed + 1.4, 4.4);

  // ---- the order being followed ----
  const hero = new Group();
  box(1.5, 0.16, 0.95, lit(PALETTE.accent, 0.75), 0, 0, 0, hero);
  box(0.34, 0.18, 0.97, lit(PALETTE.ink, 0.7), -0.58, 0, 0, hero);
  const holdFrame = new Group();
  const mHoldFrame = lit(PALETTE.hold, 1.5);
  for (const [w, d, x, z] of [[1.74, 0.07, 0, 0.56], [1.74, 0.07, 0, -0.56], [0.07, 1.19, 0.87, 0], [0.07, 1.19, -0.87, 0]] as const) {
    box(w, 0.07, d, mHoldFrame, x, 0, z, holdFrame);
  }
  hero.add(holdFrame);
  scene.add(hero);
  const tradeBolt = box(0.7, 0.14, 0.3, lit(PALETTE.ink, 1.6), 0, 0, 0);
  const tradePath = new Path([
    v(bookFront + 0.6, 0.9, 1.15), v(bookBack, 0.9, 0), v(tokStart - 0.5, 0.9, Z.settlement), v(tokEnd + 0.5, 0.9, Z.settlement),
    v(X.sinks, 1.4, Z.ledger),
  ]);

  // ---- commands and events in flight ----
  interface Mote { path: Path; phase: number; color: number; gate: number }
  const motes: Mote[] = [];
  const addMotes = (path: Path, n: number, color: number) => {
    for (let i = 0; i < n; i++) motes.push({ path, phase: (i + ((i * 0.37) % 1) * 0.6) / n, color, gate: ((motes.length * 61) % 100) / 100 });
  };
  addMotes(new Path([v(X.client + 0.5, 1.3, 0), v(bookFront - 0.4, 1.3, 0)]), 16, PALETTE.accent);
  addMotes(new Path([v(bookBack, 0.9, 0), v(tokStart - 0.5, 0.9, Z.settlement), v(tokEnd + 0.5, 0.9, Z.settlement), v(X.sinks, 1.2, Z.ledger)]), 10, PALETTE.accent);
  addMotes(new Path([v(tokEnd + 0.5, 0.9, Z.settlement), v(X.sinks, 1.2, Z.riskSync)]), 3, PALETTE.hold);
  addMotes(new Path(arc.getPoints(48)), 7, PALETTE.hold);
  addMotes(new Path([v(bookBack, 0.9, 0), v(tokStart - 0.5, 0.9, Z.marketData), v(tokEnd + 0.5, 0.9, Z.marketData), v(X.sinks, 1.5, Z.feed)]), 10, PALETTE.bid);
  for (let i = 0; i < SUBSCRIBERS; i += 2) addMotes(new Path([v(X.sinks, 1.5, Z.feed), subs[i]]), 1, PALETTE.bid);
  const moteMesh = instanced(unit, keep(new MeshBasicMaterial()), motes.length);
  motes.forEach((m, i) => moteMesh.setColorAt(i, col.set(m.color).multiplyScalar(2.6)));
  let moteShare = 1;

  // ---- lights ----
  scene.add(new HemisphereLight(0xaab2ff, 0x0a0c18, 1.1));
  const key = new DirectionalLight(0xdfe4ff, 1);
  key.position.set(-30, 60, 40);
  scene.add(key);
  const heroLight = new PointLight(PALETTE.accent, 34, 18, 1.8);
  scene.add(heroLight);
  const engineLight = new PointLight(0xffffff, 55, 26, 1.8);
  engineLight.position.set(X.engine + 2, 9, 3);
  scene.add(engineLight);
  const sinkLight = new PointLight(PALETTE.bid, 50, 26, 1.8);
  sinkLight.position.set(X.sinks - 2, 6, 0);
  scene.add(sinkLight);

  await breathe();
  // ---- post-processing ----
  // No MSAA on the composer's buffers: measured on an Intel UHD iGPU, 4x MSAA on a half-float target took
  // the engine chapter from 16.7 ms to 49.5 ms a frame. Edges are smoothed by FXAA after the output pass.
  const target = keep(new WebGLRenderTarget(4, 4, { type: HalfFloatType }));
  const composer = new EffectComposer(renderer, target);
  composer.addPass(new RenderPass(scene, camera));
  const bloom = new UnrealBloomPass(new Vector2(4, 4), 0.8, 0.55, 0.82);
  composer.addPass(bloom);
  const bokeh = new BokehPass(scene, camera, { focus: 20, aperture: 0.00009, maxblur: 0.0045 });
  composer.addPass(bokeh);
  const grade = new ShaderPass(GradeShader);
  composer.addPass(grade);
  composer.addPass(new OutputPass());
  const fxaa = new FXAAPass();
  composer.addPass(fxaa);

  // Start one step below the best and earn the way up: the first seconds (shader compile, first paint) are
  // the worst time to be expensive, and a weak GPU then never pays for a level it cannot hold.
  const governor = new QualityGovernor({ start: coarse ? 2 : 1 });
  // Last resort, when even the cheapest level cannot hold 20 fps: stop drawing every frame and draw only
  // when something changed (scroll, a simulator step, a resize). Events in flight then stand still.
  let eco = false;
  let seenWindows = 0;
  let crawl = 0;
  let dpr = 1;

  await breathe();
  // ---- simulator: the same Exchange the playground uses ----
  const seed = mulberry32(7);
  const rng = mulberry32(19);
  const ex = fundedExchange();
  for (let i = 0; i < 28; i++) perform(ex, nextAction(ex, seed, { accounts: [1, 2, 3, 4], mid: 100, cancelChance: 0.08 }));
  ex.drain();
  let logPulse = 0;
  let settlePulse = 0;
  let mdPulse = 0;
  let ledgerPulse = 0;
  let lastLog = ex.log.length;
  let lastSettle = ex.settlementStream.length;
  let lastMd = ex.marketDataStream.length;
  let lastLedger = ex.ledgerEntries.length;
  let lastTrades = ex.trades.length;
  let heroHoldBase = 0.6;
  let heroWritten = 0;
  interface Bolt { t: number; from: Vector3 }
  const bolts: Bolt[] = [];
  const boltMesh = instanced(unit, keep(new MeshBasicMaterial({ color: new Color(PALETTE.ink).multiplyScalar(1.5) })), 12);
  boltMesh.count = 0;

  const paintLedger = () => {
    const rows = ex.ledgerEntries.slice(-LEDGER_ROWS);
    const stack = [0, 0];
    rows.forEach((r, i) => {
      const side = r.delta < 0 ? 0 : 1;
      dummy.position.set(X.sinks + (side ? 0.85 : -0.85), 0.36 + stack[side]++ * 0.115, Z.ledger);
      dummy.scale.set(1.5, 0.085, 2.2);
      dummy.rotation.set(0, 0, 0);
      dummy.updateMatrix();
      ledgerRows.setMatrixAt(i, dummy.matrix);
      const fresh = i >= rows.length - 4 ? 1 + ledgerPulse * 2 : 1;
      ledgerRows.setColorAt(i, col.set(r.bucket === 'LOCKED' ? PALETTE.hold : PALETTE.ink).multiplyScalar((side ? 0.75 : 0.32) * fresh));
    });
    ledgerRows.count = rows.length;
    ledgerRows.instanceMatrix.needsUpdate = true;
    if (ledgerRows.instanceColor) ledgerRows.instanceColor.needsUpdate = true;
  };

  const syncSim = () => {
    book.set(ex.bookLevels('SELL'), ex.bookLevels('BUY'));
    const perAcct = [0, 0, 0, 0, 0];
    let n = 0;
    for (const h of ex.risk.allHolds()) {
      if (h.accountId < 1 || h.accountId > 4 || perAcct[h.accountId] >= 11 || n >= 47) continue;
      dummy.position.set(pedestalX(h.accountId), 0.6 + perAcct[h.accountId]++ * 0.2, vaultZ);
      dummy.scale.set(0.84, 0.15, 0.84);
      dummy.rotation.set(0, 0, 0);
      dummy.updateMatrix();
      holdSlabs.setMatrixAt(n++, dummy.matrix);
    }
    holdSlabs.count = n;
    holdSlabs.instanceMatrix.needsUpdate = true;
    heroHoldBase = 0.6 + perAcct[HERO_ACCOUNT] * 0.2;
    o.onStats(counts(ex));
  };

  const simStep = () => {
    perform(ex, nextAction(ex, rng, { accounts: [1, 2, 3, 4], mid: 100 }));
    ex.drain();
    if (ex.log.length !== lastLog) { lastLog = ex.log.length; logPulse = 1; }
    if (ex.settlementStream.length !== lastSettle) { lastSettle = ex.settlementStream.length; settlePulse = 1; }
    if (ex.marketDataStream.length !== lastMd) { lastMd = ex.marketDataStream.length; mdPulse = 1; }
    if (ex.ledgerEntries.length !== lastLedger) { lastLedger = ex.ledgerEntries.length; ledgerPulse = 1; }
    for (let i = lastTrades; i < ex.trades.length && bolts.length < 12; i++) {
      const t = ex.trades[i];
      // A trade leaves from the front of the best level on the maker's side.
      const makerSide = t.makerOrderId === t.buyOrderId ? 'BUY' : 'SELL';
      bolts.push({ t: 0, from: book.touch(makerSide, new Vector3()).add(book.group.position) });
    }
    lastTrades = ex.trades.length;
    syncSim();
  };

  const paintStrips = () => {
    for (let i = 0; i < LOG_CELLS; i++) {
      const fromHead = LOG_CELLS - 1 - i;
      dummy.position.set(logStart + i * 0.75, 0.36, 0);
      dummy.scale.set(0.6, 0.5, 0.95);
      dummy.rotation.set(0, 0, 0);
      dummy.updateMatrix();
      logCells.setMatrixAt(i, dummy.matrix);
      const wave = logPulse * Math.exp(-fromHead * 0.55) * 2.2;
      col.set(PALETTE.accent).multiplyScalar(0.2 + (fromHead === 0 ? 0.5 : 0) + wave);
      if (i === HERO_CELL && heroWritten > 0) col.lerp(tmpColor.set(PALETTE.ink).multiplyScalar(0.95), heroWritten);
      logCells.setColorAt(i, col);
    }
    logCells.count = LOG_CELLS;
    logCells.instanceMatrix.needsUpdate = true;
    if (logCells.instanceColor) logCells.instanceColor.needsUpdate = true;

    const s = ex.settlementStream;
    const m = ex.marketDataStream;
    for (let i = 0; i < TOKENS; i++) {
      const fromHead = TOKENS - 1 - i;
      const wave = Math.exp(-fromHead * 0.6) * 0.9;
      const se = s[s.length - 1 - fromHead];
      dummy.position.set(tokStart + i * 0.78, 0.3, Z.settlement);
      dummy.scale.set(se ? 0.52 : 0.001, 0.34, 0.8);
      dummy.updateMatrix();
      settleTokens.setMatrixAt(i, dummy.matrix);
      if (se) {
        col.set(se.kind === 'HOLD' ? PALETTE.hold : se.kind === 'TRADE' ? PALETTE.ink : PALETTE.accent)
          .multiplyScalar((se.kind === 'TRADE' ? 0.8 : 0.5) + settlePulse * wave);
        settleTokens.setColorAt(i, col);
      }
      const me = m[m.length - 1 - fromHead];
      dummy.position.set(tokStart + i * 0.78, 0.3, Z.marketData);
      dummy.scale.set(me ? 0.52 : 0.001, 0.34, 0.8);
      dummy.updateMatrix();
      mdTokens.setMatrixAt(i, dummy.matrix);
      if (me) {
        col.set(me.kind === 'trade' ? PALETTE.ink : me.side === 'BUY' ? PALETTE.bid : PALETTE.ask)
          .multiplyScalar((me.kind === 'trade' ? 0.8 : 0.5) + mdPulse * wave);
        mdTokens.setColorAt(i, col);
      }
    }
    settleTokens.count = TOKENS;
    mdTokens.count = TOKENS;
    settleTokens.instanceMatrix.needsUpdate = true;
    mdTokens.instanceMatrix.needsUpdate = true;
    if (settleTokens.instanceColor) settleTokens.instanceColor.needsUpdate = true;
    if (mdTokens.instanceColor) mdTokens.instanceColor.needsUpdate = true;
  };

  // ---- camera path ----
  let posCurve: CatmullRomCurve3 | null = null;
  let lookCurve: CatmullRomCurve3 | null = null;
  let narrow = false;
  const buildCurves = () => {
    const pos: Vector3[] = [];
    const look: Vector3[] = [];
    for (const c of CHAPTERS) {
      const t = v(c.camera.target[0], c.camera.target[1], c.camera.target[2]);
      const p = v(c.camera.position[0], c.camera.position[1], c.camera.position[2]);
      // Tall screens: pull straight back along the view direction instead of cropping the sides.
      if (narrow) p.sub(t).multiplyScalar(1.95).add(t);
      pos.push(p);
      look.push(t);
    }
    posCurve = new CatmullRomCurve3(pos, false, 'centripetal');
    lookCurve = new CatmullRomCurve3(look, false, 'centripetal');
  };

  // ---- scroll ----
  let anchors: number[] = [0];
  const measure = () => {
    const y = window.scrollY;
    const boxes = o.sections.map((el) => {
      const r = el.getBoundingClientRect();
      return { top: r.top + y, height: r.height };
    });
    const max = Math.max(1, document.documentElement.scrollHeight - window.innerHeight);
    anchors = anchorsFor(boxes, window.innerHeight, max);
  };
  let exact = 0;
  let lastExact = -1;
  let smooth = 0;
  let chapter = -1;
  let dirty = true;
  const pointer = { x: 0, y: 0, sx: 0, sy: 0 };
  const onPointer = (e: PointerEvent) => {
    pointer.x = (e.clientX / window.innerWidth) * 2 - 1;
    pointer.y = (e.clientY / window.innerHeight) * 2 - 1;
  };
  if (!reduced && !coarse) window.addEventListener('pointermove', onPointer, { passive: true });

  const resize = () => {
    const w = stage.clientWidth;
    const h = stage.clientHeight;
    if (w === 0 || h === 0) return;
    const wasNarrow = narrow;
    narrow = w < 760;
    if (narrow !== wasNarrow || !posCurve) buildCurves();
    renderer.setPixelRatio(dpr);
    renderer.setSize(w, h, false);
    composer.setPixelRatio(dpr);
    composer.setSize(w, h);
    camera.aspect = w / h;
    // Lens shift: keep the subject clear of the copy (left on wide screens, bottom on phones).
    if (narrow) camera.setViewOffset(w, h, 0, Math.round(h * 0.27), w, h);
    else camera.setViewOffset(w, h, -Math.round(w * 0.2), 0, w, h);
    camera.updateProjectionMatrix();
    measure();
    dirty = true;
  };
  const applyQuality = () => {
    const q = LEVELS[governor.level];
    dpr = Math.min(window.devicePixelRatio || 1, q.dpr);
    bloom.enabled = q.bloom;
    bokeh.enabled = q.dof;
    fxaa.enabled = q.bloom;
    moteShare = q.particles;
    resize();
  };
  const ro = new ResizeObserver(() => resize());
  ro.observe(stage);
  for (const s of o.sections) ro.observe(s);

  // ---- frame ----
  const frameLog: number[] = [];
  let frames = 0;
  let last = 0;
  let simClock = 0;
  let time = 0;
  const lookAt = new Vector3();
  const camPos = new Vector3();

  const update = (dt: number) => {
    const n = CHAPTERS.length;
    const seg = segment(smooth, n);
    const a = CHAPTERS[seg.index];
    const b = CHAPTERS[seg.next];
    const e = seg.t * seg.t * (3 - 2 * seg.t);

    // camera
    const u = smooth / (n - 1);
    posCurve!.getPoint(u, camPos);
    lookCurve!.getPoint(u, lookAt);
    pointer.sx = damp(pointer.sx, pointer.x, 3, dt);
    pointer.sy = damp(pointer.sy, pointer.y, 3, dt);
    camera.position.set(camPos.x + pointer.sx * 0.9, camPos.y - pointer.sy * 0.5, camPos.z);
    camera.fov = lerp(a.camera.fov, b.camera.fov, e) + (narrow ? 8 : 0);
    camera.updateProjectionMatrix();
    camera.lookAt(lookAt);

    // light, fog and grade follow the chapter
    bg.set(a.world.bg).lerp(tmpColor.set(b.world.bg), e);
    fog.color.copy(bg);
    fog.density = lerp(a.world.fog, b.world.fog, e);
    renderer.toneMappingExposure = lerp(a.world.exposure, b.world.exposure, e);
    bloom.strength = lerp(a.world.bloom, b.world.bloom, e);
    key.intensity = lerp(a.world.key, b.world.key, e);
    (grade.uniforms.tint.value as Vector3).set(
      lerp(a.world.tint[0], b.world.tint[0], e), lerp(a.world.tint[1], b.world.tint[1], e), lerp(a.world.tint[2], b.world.tint[2], e));
    grade.uniforms.time.value = reduced ? 0 : time;
    (bokeh.uniforms as Record<string, { value: number }>).focus.value = camera.position.distanceTo(lookAt);

    // the followed order
    const p = smooth;
    const hx = track(ORDER_TRACK, p);
    const overLog = smoothstep(2.55, 2.9, p) * (1 - smoothstep(3.25, 3.6, p));
    const intoBook = smoothstep(3.75, 4.2, p);
    const matched = smoothstep(4.2, 4.5, p);
    hero.position.set(hx, 1.3 - overLog * 0.42 - intoBook * 0.55, 0);
    hero.scale.setScalar(Math.max(0.0001, 1 - matched));
    hero.visible = matched < 0.999;
    const held = smoothstep(1.7, 2.0, p);
    holdFrame.scale.setScalar(Math.max(0.0001, held));
    holdFrame.visible = held > 0.001;
    heroHold.position.set(pedestalX(HERO_ACCOUNT), heroHoldBase + (1 - held) * 1.2, vaultZ);
    heroHold.scale.set(0.84 * held + 0.0001, 0.15 * held + 0.0001, 0.84 * held + 0.0001);
    heroHold.visible = held > 0.001 && p < 6.2;
    heroWritten = smoothstep(2.85, 3.05, p);
    for (const f of gates) {
      const d = hx - f.x;
      f.mat.emissiveIntensity = 0.3 + 2.6 * Math.exp(-(d * d) / 0.9) * (1 - matched);
    }
    // the trade it produced
    tradePath.at(smoothstep(4.35, 6.0, p), tradeBolt.position);
    const tradeVis = smoothstep(4.3, 4.5, p) * (1 - smoothstep(6.0, 6.3, p));
    tradeBolt.scale.set(0.7 * tradeVis + 0.0001, 0.14, 0.3);
    tradeBolt.visible = tradeVis > 0.001;
    if (tradeVis > 0.5) heroLight.position.copy(tradeBolt.position).setY(2.2);
    else heroLight.position.set(hx, 2.4, 1.2);
    heroLight.intensity = 34 * (1 - 0.65 * intoBook * (1 - tradeVis));
    heroLight.color.set(PALETTE.accent).lerp(tmpColor.set(PALETTE.hold), held * (1 - matched) * 0.8).lerp(tmpColor.set(PALETTE.ink), tradeVis);
    engineLight.intensity = 16 + 22 * smoothstep(3.2, 4, p) * (1 - smoothstep(4.8, 5.6, p)) + 10 * smoothstep(6.5, 7, p);
    sinkLight.intensity = 14 + 44 * smoothstep(5.2, 6, p);

    // pulses decay
    const decay = Math.exp(-dt * 2.4);
    logPulse *= decay; settlePulse *= decay; mdPulse *= decay; ledgerPulse *= decay;
    paintStrips();
    paintLedger();

    // commands and events in flight
    for (let i = 0; i < motes.length; i++) {
      const m = motes[i];
      if (m.gate >= moteShare) { dummy.scale.setScalar(0.0001); dummy.position.set(0, -5, 0); }
      else {
        const uu = (m.phase + (time * 5.5) / m.path.length) % 1;
        m.path.at(uu, dummy.position);
        const fade = Math.min(1, uu * 12, (1 - uu) * 12);
        dummy.scale.set(0.42 * fade + 0.0001, 0.11, 0.11);
      }
      dummy.rotation.set(0, 0, 0);
      dummy.updateMatrix();
      moteMesh.setMatrixAt(i, dummy.matrix);
    }
    moteMesh.count = motes.length;
    moteMesh.instanceMatrix.needsUpdate = true;

    // trades leaving the book
    let bi = 0;
    for (let i = bolts.length - 1; i >= 0; i--) {
      const bo = bolts[i];
      bo.t += dt * 0.55;
      if (bo.t >= 1) { bolts.splice(i, 1); continue; }
      tradePath.at(bo.t, tmp);
      if (bo.t < 0.12) tmp.lerpVectors(bo.from, tradePath.at(0.12, tmp2), bo.t / 0.12);
      dummy.position.copy(tmp);
      dummy.scale.set(0.55, 0.1, 0.16);
      dummy.updateMatrix();
      boltMesh.setMatrixAt(bi++, dummy.matrix);
    }
    boltMesh.count = bi;
    boltMesh.instanceMatrix.needsUpdate = true;

    book.tick(dt);
    // A station's name shows at reading distance only: close up the page copy names it, far away it is noise.
    for (const l of labels) {
      l.quaternion.copy(camera.quaternion);
      const d = l.position.distanceTo(camera.position);
      (l.material as MeshBasicMaterial).opacity = 0.9 * smoothstep(15, 21, d) * (1 - smoothstep(46, 64, d));
    }
  };

  const render = () => {
    if (bloom.enabled || bokeh.enabled) composer.render();
    else renderer.render(scene, camera);
  };

  let pinned = false;
  let ambient = true;
  let cpuSum = 0;
  let cpuN = 0;
  const frame = (now: number) => {
    const t0 = performance.now();
    const interval = last ? now - last : 16.7;
    last = now;
    const dt = Math.min(interval / 1000, 1 / 30);
    exact = progressAt(window.scrollY, anchors);
    const active = activeChapter(exact, CHAPTERS.length);
    if (active !== chapter) { chapter = active; o.onChapter(active); dirty = true; }
    if (exact !== lastExact) { lastExact = exact; dirty = true; }
    if (reduced) {
      // No travel and nothing ambient: one composed still per chapter.
      if (!dirty) return;
      smooth = active;
      dirty = false;
      update(0);
      book.tick(1);
      render();
      return;
    }
    if (ambient) simClock += dt;
    if (simClock > 1.15) { simClock = 0; simStep(); dirty = true; }
    if (eco) {
      if (!dirty && smooth === exact && !book.moving) return;
      dirty = false;
    } else if (ambient) time += dt;
    smooth = damp(smooth, exact, 5.2, dt);
    if (Math.abs(smooth - exact) < 0.0002) smooth = exact;
    update(dt);
    render();
    frames += 1;
    if (frameLog.length < 6000) frameLog.push(interval);
    if (!pinned && !eco) {
      // Frames this slow never reach the governor's average (it ignores stalls), so count them here.
      crawl = interval > 110 ? crawl + 1 : Math.max(0, crawl - 1);
      if (crawl >= 10) { eco = true; governor.level = LEVELS.length - 1; applyQuality(); }
      if (governor.sample(interval) != null) applyQuality();
      if (governor.windows !== seenWindows) {
        seenWindows = governor.windows;
        if (governor.level === LEVELS.length - 1 && governor.lastAverage > 50) eco = true;
      }
    }
    cpuSum += performance.now() - t0;
    cpuN += 1;
  };

  // ---- start ----
  syncSim();
  applyQuality();
  smooth = exact = progressAt(window.scrollY, anchors);
  update(0);
  book.tick(1);
  // Build every shader program before the first frame, off the main thread where the browser allows it.
  // A program's identity includes where it draws to (the composer's linear buffer or the screen), so the
  // scene is compiled for both, and the post-processing materials are compiled too. Measured: without
  // this the first composer frame was a single 2.5 s task.
  const warm = new Scene();
  const seen = new Set<Material>();
  const collect = (x: unknown): void => {
    if (Array.isArray(x)) x.forEach(collect);
    else if (x && (x as Material).isMaterial && !seen.has(x as Material)) {
      seen.add(x as Material);
      const m = new Mesh(unit, x as Material);
      m.frustumCulled = false;
      warm.add(m);
    }
  };
  for (const pass of composer.passes) for (const value of Object.values(pass as unknown as Record<string, unknown>)) collect(value);
  // One object at a time with a yield in between, so the main thread is never held for long.
  const compileSliced = async (root: Scene, buffer: WebGLRenderTarget | null) => {
    for (const child of [...root.children]) {
      renderer.setRenderTarget(buffer);
      renderer.compile(child, camera, root);
      renderer.setRenderTarget(null);
      await breathe();
    }
    renderer.setRenderTarget(buffer);
    await renderer.compileAsync(root, camera);
    renderer.setRenderTarget(null);
  };
  try {
    await compileSliced(scene, composer.renderTarget1);
    await compileSliced(warm, composer.renderTarget1);
    await compileSliced(scene, null);
  } catch {
    renderer.setRenderTarget(null);
  }
  render();

  let running = false;
  let onScreen = true;
  const sync = () => {
    const want = onScreen && !document.hidden;
    if (want === running) return;
    running = want;
    last = 0;
    renderer.setAnimationLoop(want ? frame : null);
  };
  const io = new IntersectionObserver((entries) => { onScreen = entries[entries.length - 1].isIntersecting; sync(); });
  io.observe(stage);
  const onVisibility = () => sync();
  document.addEventListener('visibilitychange', onVisibility);
  const onLost = (e: Event) => { e.preventDefault(); o.onLost(); };
  canvas.addEventListener('webglcontextlost', onLost);
  sync();

  return {
    debug: () => ({
      level: governor.level, avgMs: governor.lastAverage, calls: renderer.info.render.calls,
      triangles: renderer.info.render.triangles, dpr, frames, eco, cpuMs: cpuN ? cpuSum / cpuN : 0,
      takeFrames: () => frameLog.splice(0, frameLog.length),
    }),
    setAmbient: (on) => { ambient = on; },
    force: (level) => {
      pinned = level != null;
      eco = false;
      if (level != null) { governor.level = Math.max(0, Math.min(LEVELS.length - 1, level)); applyQuality(); }
      cpuSum = 0; cpuN = 0;
    },
    dispose: () => {
      renderer.setAnimationLoop(null);
      io.disconnect();
      ro.disconnect();
      document.removeEventListener('visibilitychange', onVisibility);
      window.removeEventListener('pointermove', onPointer);
      canvas.removeEventListener('webglcontextlost', onLost);
      book.dispose();
      for (const d of disposables) d.dispose();
      bloom.dispose();
      bokeh.dispose();
      fxaa.dispose();
      composer.dispose();
      renderer.dispose();
    },
  };
}
