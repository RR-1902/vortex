import { useEffect, useRef, useState } from 'react';
import {
  ACESFilmicToneMapping, Color, DirectionalLight, FogExp2, HemisphereLight, Mesh, MeshStandardMaterial, PerspectiveCamera,
  PlaneGeometry, PointLight, Scene, SRGBColorSpace, WebGLRenderer,
} from 'three';
import { useReducedMotion } from '../lib/hooks';
import type { LevelView } from '../sim/types';
import { Book3D, PALETTE } from '../world/book3d';
import { damp } from '../world/conductor';

interface View { set: (asks: LevelView[], bids: LevelView[], focus: number | null) => void; turn: (by: number) => void; dispose: () => void }

function createView(canvas: HTMLCanvasElement, box: HTMLElement, reduced: boolean): View {
  const renderer = new WebGLRenderer({ canvas, antialias: true, powerPreference: 'low-power' });
  renderer.toneMapping = ACESFilmicToneMapping;
  renderer.outputColorSpace = SRGBColorSpace;
  const scene = new Scene();
  scene.background = new Color(0x070a14);
  scene.fog = new FogExp2(0x070a14, 0.022);
  const camera = new PerspectiveCamera(36, 1, 0.5, 120);
  const floorGeo = new PlaneGeometry(80, 80);
  const floorMat = new MeshStandardMaterial({ color: PALETTE.floor, roughness: 0.45, metalness: 0.7 });
  const floor = new Mesh(floorGeo, floorMat);
  floor.rotation.x = -Math.PI / 2;
  scene.add(floor);
  scene.add(new HemisphereLight(0x9aa4ff, 0x04050a, 0.7));
  const key = new DirectionalLight(0xdfe4ff, 1.1);
  key.position.set(-6, 12, 8);
  scene.add(key);
  const glow = new PointLight(0xffffff, 40, 26, 1.8);
  glow.position.set(-2, 5, 0);
  scene.add(glow);
  const font = getComputedStyle(document.documentElement).getPropertyValue('--body').trim() || 'system-ui, sans-serif';
  const book = new Book3D({ font: `600 44px ${font}` });
  scene.add(book.group);

  let angle = 0.5;
  let target = 0.5;
  let raf = 0;
  let last = 0;
  let disposed = false;
  const place = () => {
    const r = 21;
    camera.position.set(-0.5 - Math.sin(angle) * r * 0.55, 11.5, Math.cos(angle) * r);
    camera.lookAt(0.2, 0.3, 0);
  };
  const frame = (now: number) => {
    raf = 0;
    if (disposed) return;
    const dt = reduced ? 1 : Math.min((last ? now - last : 16) / 1000, 1 / 30);
    last = now;
    angle = reduced ? target : damp(angle, target, 12, dt);
    place();
    book.tick(dt);
    renderer.render(scene, camera);
    // Render on demand: stop as soon as nothing is moving.
    if (book.moving || Math.abs(angle - target) > 0.0005) invalidate();
    else last = 0;
  };
  const invalidate = () => { if (!raf && !disposed) raf = requestAnimationFrame(frame); };
  const resize = () => {
    const w = box.clientWidth;
    const h = box.clientHeight;
    if (!w || !h) return;
    renderer.setPixelRatio(Math.min(window.devicePixelRatio || 1, 1.5));
    renderer.setSize(w, h, false);
    camera.aspect = w / h;
    camera.fov = w < 520 ? 48 : 36;
    camera.updateProjectionMatrix();
    invalidate();
  };
  const ro = new ResizeObserver(resize);
  ro.observe(box);

  // Drag to turn the book: the view follows the pointer one to one and settles when released.
  let dragX: number | null = null;
  const down = (e: PointerEvent) => { dragX = e.clientX; canvas.setPointerCapture(e.pointerId); };
  const move = (e: PointerEvent) => {
    if (dragX == null) return;
    target = Math.max(-1.1, Math.min(1.1, target - (e.clientX - dragX) * 0.006));
    dragX = e.clientX;
    invalidate();
  };
  const up = () => { dragX = null; };
  canvas.addEventListener('pointerdown', down);
  canvas.addEventListener('pointermove', move);
  canvas.addEventListener('pointerup', up);
  canvas.addEventListener('pointercancel', up);

  return {
    set: (asks, bids, focus) => {
      book.set(asks, bids);
      if (focus != null) book.flash(focus);
      invalidate();
    },
    turn: (by) => { target = Math.max(-1.1, Math.min(1.1, target + by)); invalidate(); },
    dispose: () => {
      disposed = true;
      cancelAnimationFrame(raf);
      ro.disconnect();
      canvas.removeEventListener('pointerdown', down);
      canvas.removeEventListener('pointermove', move);
      canvas.removeEventListener('pointerup', up);
      canvas.removeEventListener('pointercancel', up);
      book.dispose();
      floorGeo.dispose();
      floorMat.dispose();
      renderer.dispose();
    },
  };
}

/**
 * The engine's book in 3D, driven by the simulator's real levels. A second view of the same data as the
 * queue list: the list stays the accessible one, this canvas carries a text summary.
 */
export default function Book3DView(props: { asks: LevelView[]; bids: LevelView[]; focus: number | null; version: number }) {
  const reduced = useReducedMotion();
  const box = useRef<HTMLDivElement>(null);
  const canvas = useRef<HTMLCanvasElement>(null);
  const view = useRef<View | null>(null);
  const [failed, setFailed] = useState(false);

  useEffect(() => {
    try {
      view.current = createView(canvas.current!, box.current!, reduced);
    } catch {
      setFailed(true);
      return;
    }
    return () => { view.current?.dispose(); view.current = null; };
  }, [reduced]);

  // `version` changes whenever the simulator was touched; the level arrays themselves are rebuilt each render.
  useEffect(() => {
    view.current?.set(props.asks, props.bids, props.focus);
    // eslint-disable-next-line react-hooks/exhaustive-deps
  }, [props.version, props.focus, reduced]);

  const orders = (ls: LevelView[]) => ls.reduce((a, l) => a + l.orders.length, 0);
  const summary = `3D view of the order book: ${props.asks.length} ask levels holding ${orders(props.asks)} orders, ${props.bids.length} bid levels holding ${orders(props.bids)} orders. The Queues tab lists every order.`;
  if (failed) return <p className="notice">This browser cannot draw the 3D view (no WebGL). The Queues tab shows the same book.</p>;
  return (
    <div className="book3d">
      <div className="book3d__stage dark" ref={box}>
        <canvas ref={canvas} role="img" aria-label={summary} />
      </div>
      <div className="row book3d__bar">
        <button type="button" className="btn btn--sm" onClick={() => view.current?.turn(-0.35)}>Turn left</button>
        <button type="button" className="btn btn--sm" onClick={() => view.current?.turn(0.35)}>Turn right</button>
        <span className="small muted">Drag to turn. Each block is one resting order; its length is the quantity left, oldest at the front.</span>
      </div>
    </div>
  );
}
