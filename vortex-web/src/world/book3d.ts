// The order book as geometry: one block per resting order, laid out by bookLayout.ts.
// Shared by the Home scroll world and the Playground's 3D view. Everything is instanced: the whole
// book is four draw calls plus one small label plane per visible price level.

import {
  BoxGeometry, CanvasTexture, Color, DynamicDrawUsage, Group, InstancedMesh, Mesh, MeshBasicMaterial,
  MeshStandardMaterial, Object3D, PlaneGeometry, SRGBColorSpace, Vector3,
} from 'three';
import type { LevelView, Side } from '../sim/types';
import { BLOCK_DEPTH, BLOCK_HEIGHT, laneY, laneZ, layoutBook, type BlockSpec } from './bookLayout';
import { damp } from './conductor';

export const PALETTE = {
  accent: 0x8f8bff, bid: 0x35d9bb, ask: 0xff6b93, hold: 0xffb347,
  acct: [0x8f8bff, 0xa99bff, 0xe9ad4a, 0x62bdf1, 0xe08ad6],
  ink: 0xe9ecf8, struct: 0x262e56, floor: 0x0a0d1a,
} as const;

interface Item {
  spec: BlockSpec;
  x: number; y: number; z: number; len: number;
  /** 0..1 appear; counts down from 1 while dying. */
  life: number;
  dying: boolean;
  flash: number;
}

const FRONT = -6;
const MAX_LEVELS = 6;
const RUN = 12.6;

/** Adds `diffuse * glow` to the emissive term, so an instance's own colour is also what it emits. */
function selfLit(mat: MeshStandardMaterial, glow: number): MeshStandardMaterial {
  mat.onBeforeCompile = (shader) => {
    shader.uniforms.uGlow = { value: glow };
    shader.fragmentShader = shader.fragmentShader
      .replace('#include <common>', '#include <common>\nuniform float uGlow;')
      .replace('#include <emissivemap_fragment>', '#include <emissivemap_fragment>\ntotalEmissiveRadiance += diffuseColor.rgb * uGlow;');
  };
  return mat;
}

export class Book3D {
  readonly group = new Group();
  private readonly items = new Map<number, Item>();
  private readonly blocks: InstancedMesh;
  private readonly stubs: InstancedMesh;
  private readonly lanes: InstancedMesh;
  private readonly labels: Array<{ mesh: Mesh; tex: CanvasTexture; ctx: CanvasRenderingContext2D; text: string }> = [];
  private readonly dummy = new Object3D();
  private readonly color = new Color();
  private readonly capacity: number;
  private laneCount = 0;
  private font: string;
  /** True while something is still moving; lets an on-demand renderer stop when the book is at rest. */
  moving = true;
  hidden = 0;

  constructor(opts: { capacity?: number; font?: string } = {}) {
    this.capacity = opts.capacity ?? 160;
    this.font = opts.font ?? '600 44px system-ui, sans-serif';

    const blockGeo = new BoxGeometry(1, BLOCK_HEIGHT, BLOCK_DEPTH);
    this.blocks = new InstancedMesh(blockGeo, selfLit(new MeshStandardMaterial({ roughness: 0.35, metalness: 0.1 }), 0.6), this.capacity);
    const stubGeo = new BoxGeometry(0.16, BLOCK_HEIGHT + 0.08, BLOCK_DEPTH + 0.06);
    this.stubs = new InstancedMesh(stubGeo, selfLit(new MeshStandardMaterial({ roughness: 0.4 }), 0.9), this.capacity);
    const laneGeo = new BoxGeometry(RUN + 1.2, 0.08, BLOCK_DEPTH + 0.2);
    this.lanes = new InstancedMesh(laneGeo, selfLit(new MeshStandardMaterial({ roughness: 0.7, metalness: 0.2 }), 0.05), MAX_LEVELS * 2);
    for (const m of [this.blocks, this.stubs, this.lanes]) {
      m.instanceMatrix.setUsage(DynamicDrawUsage);
      m.count = 0;
      m.frustumCulled = false;
      // Allocate instanceColor up front so the shader variant never changes after the first compile.
      m.setColorAt(0, this.color.set(0xffffff));
      this.group.add(m);
    }

    const labelGeo = new PlaneGeometry(1.5, 0.75);
    for (let i = 0; i < MAX_LEVELS * 2; i++) {
      const canvas = document.createElement('canvas');
      canvas.width = 128;
      canvas.height = 64;
      const tex = new CanvasTexture(canvas);
      tex.colorSpace = SRGBColorSpace;
      const mesh = new Mesh(labelGeo, new MeshBasicMaterial({ map: tex, transparent: true, depthWrite: false, toneMapped: false }));
      mesh.rotation.x = -Math.PI / 2.6;
      mesh.visible = false;
      this.group.add(mesh);
      this.labels.push({ mesh, tex, ctx: canvas.getContext('2d')!, text: '' });
    }
  }

  /** Give the book the engine's current levels. asks: lowest first. bids: highest first. */
  set(asks: readonly LevelView[], bids: readonly LevelView[]): void {
    const layout = layoutBook(asks, bids, { maxLevels: MAX_LEVELS, front: FRONT, maxRun: RUN });
    this.hidden = layout.hidden;
    const seen = new Set<number>();
    for (const spec of layout.blocks) {
      seen.add(spec.orderId);
      const it = this.items.get(spec.orderId);
      if (it && !it.dying) {
        if (spec.qty < it.spec.qty) it.flash = 1; // partly filled
        it.spec = spec;
      } else if (this.items.size < this.capacity) {
        // A new order joins at the back of its queue: it slides in from behind.
        this.items.set(spec.orderId, { spec, x: spec.x + 2.5, y: spec.y + 0.6, z: spec.z, len: spec.len, life: 0, dying: false, flash: 0 });
      }
    }
    for (const [id, it] of this.items) {
      if (!seen.has(id) && !it.dying) { it.dying = true; it.life = 1; it.flash = 1; }
    }
    this.laneCount = layout.lanes.length;
    layout.lanes.forEach((l, i) => {
      this.dummy.position.set(FRONT + RUN / 2 - 0.4, l.y - BLOCK_HEIGHT / 2 - 0.05, l.z);
      this.dummy.scale.set(1, 1, 1);
      this.dummy.updateMatrix();
      this.lanes.setMatrixAt(i, this.dummy.matrix);
      this.lanes.setColorAt(i, this.color.set(l.side === 'BUY' ? PALETTE.bid : PALETTE.ask).multiplyScalar(l.level === 0 ? 0.3 : 0.12));
      this.label(i, l.side, l.level, String(l.price));
    });
    for (let i = layout.lanes.length; i < this.labels.length; i++) this.labels[i].mesh.visible = false;
    this.lanes.count = this.laneCount;
    this.lanes.instanceMatrix.needsUpdate = true;
    if (this.lanes.instanceColor) this.lanes.instanceColor.needsUpdate = true;
    this.moving = true;
  }

  private label(i: number, side: Side, level: number, text: string): void {
    const l = this.labels[i];
    l.mesh.visible = true;
    l.mesh.position.set(FRONT + RUN + 1.1, laneY(level) + 0.25, laneZ(side, level));
    const key = `${side}${text}`;
    if (l.text === key) return;
    l.text = key;
    const { ctx } = l;
    ctx.clearRect(0, 0, 128, 64);
    ctx.font = this.font;
    ctx.textAlign = 'left';
    ctx.textBaseline = 'middle';
    ctx.fillStyle = side === 'BUY' ? '#5ee6cd' : '#ff8fae';
    ctx.fillText(text, 6, 34);
    l.tex.needsUpdate = true;
  }

  /** Front of the best level on one side, in the book's own coordinates: where a match happens. */
  touch(side: Side, out: Vector3): Vector3 {
    return out.set(FRONT + 0.6, laneY(0) + 0.3, laneZ(side, 0));
  }

  /** Light an order up (the one a reader just placed, or the one being matched). */
  flash(orderId: number): void {
    const it = this.items.get(orderId);
    if (it) { it.flash = 1; this.moving = true; }
  }

  tick(dt: number): void {
    if (!this.moving) return;
    let i = 0;
    let busy = false;
    for (const [id, it] of this.items) {
      if (it.dying) {
        it.life -= dt * 3.2;
        if (it.life <= 0) { this.items.delete(id); continue; }
        busy = true;
      } else {
        const s = it.spec;
        it.x = damp(it.x, s.x, 9, dt);
        it.y = damp(it.y, s.y, 9, dt);
        it.z = damp(it.z, s.z, 9, dt);
        it.len = damp(it.len, s.len, 12, dt);
        it.life = Math.min(1, it.life + dt * 4);
        if (it.life < 1 || Math.abs(it.x - s.x) > 0.002 || Math.abs(it.len - s.len) > 0.002) busy = true;
      }
      if (it.flash > 0) { it.flash = Math.max(0, it.flash - dt * 2.2); busy = true; }
      const k = it.dying ? it.life : it.life * (2 - it.life);
      this.dummy.position.set(it.x, it.y, it.z);
      this.dummy.scale.set(Math.max(0.001, it.len * k), k, k);
      this.dummy.updateMatrix();
      this.blocks.setMatrixAt(i, this.dummy.matrix);
      const side = it.spec.side === 'BUY' ? PALETTE.bid : PALETTE.ask;
      this.blocks.setColorAt(i, this.color.set(side).multiplyScalar(0.8 + it.flash * 2.4));
      this.dummy.position.set(it.x - (it.len * k) / 2 + 0.08, it.y, it.z);
      this.dummy.scale.set(1, k, k);
      this.dummy.updateMatrix();
      this.stubs.setMatrixAt(i, this.dummy.matrix);
      this.stubs.setColorAt(i, this.color.set(PALETTE.acct[it.spec.accountId] ?? PALETTE.ink));
      i += 1;
    }
    this.blocks.count = i;
    this.stubs.count = i;
    this.blocks.instanceMatrix.needsUpdate = true;
    this.stubs.instanceMatrix.needsUpdate = true;
    if (this.blocks.instanceColor) this.blocks.instanceColor.needsUpdate = true;
    if (this.stubs.instanceColor) this.stubs.instanceColor.needsUpdate = true;
    this.moving = busy;
  }

  dispose(): void {
    for (const m of [this.blocks, this.stubs, this.lanes]) {
      m.geometry.dispose();
      (m.material as MeshStandardMaterial).dispose();
      m.dispose();
    }
    for (const l of this.labels) {
      l.tex.dispose();
      (l.mesh.material as MeshBasicMaterial).dispose();
    }
    this.labels[0]?.mesh.geometry.dispose();
  }
}
