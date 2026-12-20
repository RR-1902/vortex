import { useEffect, useRef } from 'react';
import { Link, Navigate, NavLink, useParams } from 'react-router-dom';
import { LESSONS } from '../lessons';

export function Learn() {
  const { slug } = useParams();
  const i = LESSONS.findIndex((l) => l.slug === slug);
  const toc = useRef<HTMLOListElement>(null);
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
          <h1 style={{ fontSize: 'clamp(2rem, 4.6vw, 3.1rem)' }}>{lesson.title}</h1>
          <p className="lede">{lesson.blurb}</p>
        </header>
        <Body />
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
