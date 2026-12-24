// Adaptive quality: watch real frame times and step the renderer down (or carefully back up).
// Pure logic so it can be tested without a GPU.

export interface QualityLevel {
  /** Upper bound for the canvas pixel ratio. */
  dpr: number;
  bloom: boolean;
  dof: boolean;
  /** Share of the flow particles that are drawn. */
  particles: number;
  /**
   * Mean frame time this level may cost before it is given up. The top level is held to 60 fps; the levels
   * that still have bloom are allowed about 40 fps, because losing the grade costs the scene more than a
   * few dropped frames do (measured on an Intel UHD iGPU: level 1 averages 20 ms, level 3 16.7 ms).
   */
  budgetMs: number;
}

export const LEVELS: readonly QualityLevel[] = [
  { dpr: 1.75, bloom: true, dof: true, particles: 1, budgetMs: 21 },
  { dpr: 1.5, bloom: true, dof: false, particles: 1, budgetMs: 25 },
  { dpr: 1.25, bloom: true, dof: false, particles: 0.6, budgetMs: 25 },
  { dpr: 1, bloom: false, dof: false, particles: 0.35, budgetMs: 50 },
];

export interface GovernorOptions {
  /** Start level (0 = best). */
  start?: number;
  /** Overrides every level's own budget (for tests). */
  slowMs?: number;
  /**
   * Average frame time below this, for long enough, tries one level up. The default sits just above one
   * 60 Hz refresh: under vsync a frame can never read faster than that, so "no dropped frames" is the
   * only evidence of headroom there is. If the higher level then proves slow it is ruled out for good.
   */
  fastMs?: number;
  /** Frames averaged before a decision. */
  window?: number;
  /** A window also closes once it has covered this much time, so slow devices are not kept waiting. */
  windowMs?: number;
  /** Consecutive fast windows needed before stepping up. */
  upWindows?: number;
  /** After this many step-ups the governor stops trying, so it cannot oscillate forever. */
  maxUps?: number;
}

export class QualityGovernor {
  level: number;
  private sum = 0;
  private frames = 0;
  private fastRuns = 0;
  private ups = 0;
  private floor = 0;
  private readonly slowMs: number | null;
  private readonly fastMs: number;
  private readonly window: number;
  private readonly windowMs: number;
  private readonly upWindows: number;
  private readonly maxUps: number;
  /** Mean frame time of the last completed window, for reporting. */
  lastAverage = 0;
  /** Completed windows so far. */
  windows = 0;

  constructor(o: GovernorOptions = {}) {
    this.level = o.start ?? 0;
    this.slowMs = o.slowMs ?? null;
    this.fastMs = o.fastMs ?? 17.6;
    this.window = o.window ?? 45;
    this.windowMs = o.windowMs ?? 1200;
    this.upWindows = o.upWindows ?? 4;
    this.maxUps = o.maxUps ?? 2;
  }

  /**
   * Feed one frame's duration in milliseconds. Returns the new level when it changed, otherwise null.
   * Frames longer than 250 ms are tab switches or stalls, not rendering cost, and are ignored.
   */
  sample(ms: number): number | null {
    if (!(ms > 0) || ms > 250) return null;
    this.sum += ms;
    this.frames += 1;
    if (this.frames < this.window && !(this.sum >= this.windowMs && this.frames >= 6)) return null;
    const avg = this.sum / this.frames;
    this.lastAverage = avg;
    this.windows += 1;
    this.sum = 0;
    this.frames = 0;
    if (avg > (this.slowMs ?? LEVELS[this.level].budgetMs) && this.level < LEVELS.length - 1) {
      // A level that proved too slow is never tried again.
      this.floor = this.level + 1;
      this.level += 1;
      this.fastRuns = 0;
      return this.level;
    }
    if (avg < this.fastMs && this.level > this.floor && this.ups < this.maxUps) {
      if (++this.fastRuns >= this.upWindows) {
        this.level -= 1;
        this.ups += 1;
        this.fastRuns = 0;
        return this.level;
      }
    } else {
      this.fastRuns = 0;
    }
    return null;
  }
}
