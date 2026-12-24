import { lazy, type ComponentType, type LazyExoticComponent } from 'react';
import { LESSONS as META, type LessonMeta } from './list';

// One chunk per lesson: opening a lesson downloads that lesson, not all eight.
const BODY: Record<string, LazyExoticComponent<ComponentType>> = {
  'price-time-priority': lazy(() => import('./PriceTime').then((m) => ({ default: m.PriceTime }))),
  'order-types': lazy(() => import('./OrderTypes').then((m) => ({ default: m.OrderTypes }))),
  'holds': lazy(() => import('./Holds').then((m) => ({ default: m.Holds }))),
  'double-entry': lazy(() => import('./DoubleEntry').then((m) => ({ default: m.DoubleEntry }))),
  'recovery': lazy(() => import('./Recovery').then((m) => ({ default: m.Recovery }))),
  'safe-retries': lazy(() => import('./Retries').then((m) => ({ default: m.Retries }))),
  'one-stream': lazy(() => import('./OneStream').then((m) => ({ default: m.OneStream }))),
  'fan-out': lazy(() => import('./FanOut').then((m) => ({ default: m.FanOut }))),
};

export interface Lesson extends LessonMeta { Component: LazyExoticComponent<ComponentType> }

export const LESSONS: Lesson[] = META.map((m) => ({ ...m, Component: BODY[m.slug] }));
