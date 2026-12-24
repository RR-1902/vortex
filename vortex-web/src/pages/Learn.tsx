import { Suspense, useEffect, useRef } from 'react';
import { Link, Navigate, NavLink, useParams } from 'react-router-dom';
import { Kinetic } from '../components/Kinetic';
import { LESSONS } from '../lessons';
import { useTitle } from '../lib/hooks';

export function Learn() {
  const { slug } = useParams();
  const i = LESSONS.findIndex((l) => l.slug === slug);
  const toc = useRef<HTMLOListElement>(null);
  useTitle(i >= 0 ? LESSONS[i].title : 'Learn');
  // On narrow screens the lesson list is a horizontal strip: keep the current lesson in view.
  useEffect(() => {
    const list = toc.current;
    const cur = list?.querySelector<HTMLElement>('[aria-current="page"]');
    if (list && cur && list.scrollWidth > list.clientWidth) list.scrollLeft = cur.offsetLeft - 12;
  }, [slug]);
  if (i < 0) return <Navigate to={`/learn/${LESSONS[0].slug}`} replace />;
  const lesson = LESSONS[i];
  const prev = LESSONS[i - 1];
  const next = LESSONS[i + 1];
  const Body = lesson.Component;
  return (
    <div className="learn">
      <nav className="learn__toc" aria-label="Lessons">
        <ol ref={toc}>
          {LESSONS.map((l) => (
            <li key={l.slug}><NavLink to={`/learn/${l.slug}`}><span>{l.title}</span></NavLink></li>
          ))}
        </ol>
      </nav>
      <article className="lesson" key={lesson.slug}>
        <header className="stack" style={{ gap: '0.6rem' }}>
          <span className="lesson__count">Lesson {i + 1} of {LESSONS.length}</span>
          <Kinetic as="h1" className="page-title" text={lesson.title} />
          <p className="lede">{lesson.blurb}</p>
        </header>
        <Suspense fallback={<div className="stack skel-page" aria-busy="true"><p className="sr-only" role="status">Loading the lesson…</p><div className="skel skel--line" /><div className="skel skel--line" style={{ width: '80%' }} /><div className="skel skel--block" /></div>}>
          <Body />
        </Suspense>
        <footer className="lesson__nav">
          {prev ? <Link className="btn" to={`/learn/${prev.slug}`}>Back: {prev.title}</Link> : <span />}
          {next
            ? <Link className="btn btn--primary" to={`/learn/${next.slug}`}>Next: {next.title}</Link>
            : <Link className="btn btn--primary" to="/playground">Try it all in the playground</Link>}
        </footer>
      </article>
    </div>
  );
}
