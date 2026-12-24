import { useMemo } from 'react';
import { Navigate, NavLink, useParams } from 'react-router-dom';
import { Markdown, type LinkResolver } from '../components/Markdown';
import { useTitle } from '../lib/hooks';
import { parseMarkdown, sectionUnder, stripInline, titleOf, type Block } from '../lib/md';

// Everything is read from ../docs at build time. A new docs/adr/NNNN-*.md appears here with no code change.
const adrFiles = import.meta.glob('../../../docs/adr/*.md', { query: '?raw', import: 'default', eager: true }) as Record<string, string>;
const logFiles = import.meta.glob('../../../docs/ENGINEERING_LOG.md', { query: '?raw', import: 'default', eager: true }) as Record<string, string>;
const readmeFiles = import.meta.glob('../../../README.md', { query: '?raw', import: 'default', eager: true }) as Record<string, string>;

const REPO = 'https://github.com/RR-1902/vortex/blob/main/';

interface Doc { slug: string; num: string; title: string; blocks: Block[]; skipTitle: boolean; source: string }

function build(): Doc[] {
  const docs: Doc[] = [];
  const readme = Object.values(readmeFiles)[0];
  if (readme) {
    const bugs = sectionUnder(parseMarkdown(readme), /bugs found/i);
    if (bugs.length) docs.push({ slug: 'bugs', num: '', title: 'Bugs found and fixed', blocks: bugs, skipTitle: false, source: 'README.md' });
  }
  const log = Object.values(logFiles)[0];
  if (log) {
    const blocks = parseMarkdown(log);
    docs.push({ slug: 'engineering-log', num: '', title: titleOf(blocks) ?? 'Engineering log', blocks, skipTitle: true, source: 'docs/ENGINEERING_LOG.md' });
  }
  const adrs = Object.entries(adrFiles)
    .map(([path, text]) => ({ file: path.split('/').pop()!, text }))
    .sort((a, b) => a.file.localeCompare(b.file));
  for (const { file, text } of adrs) {
    const slug = file.replace(/\.md$/i, '');
    const blocks = parseMarkdown(text);
    const isIndex = /^readme$/i.test(slug);
    const num = /^(\d+)/.exec(slug)?.[1] ?? '';
    const raw = titleOf(blocks) ?? slug;
    const title = isIndex ? 'How decisions are recorded' : raw.replace(/^ADR\s*\d+\s*[:—–-]\s*/i, '');
    docs.push({ slug: isIndex ? 'about' : slug, num, title, blocks, skipTitle: true, source: `docs/adr/${file}` });
  }
  // The index of ADRs reads best last.
  return [...docs.filter((d) => d.slug !== 'about'), ...docs.filter((d) => d.slug === 'about')];
}

const DOCS = build();

const resolve: LinkResolver = (href) => {
  if (/^https?:\/\//.test(href)) return { href };
  if (href.startsWith('#')) return null;
  const file = href.split('#')[0].split('/').pop() ?? '';
  const slug = file.replace(/\.md$/i, '');
  if (/\.md$/i.test(file)) {
    if (/^readme$/i.test(slug) && href.includes('adr')) return { to: '/decisions/about' };
    if (DOCS.some((d) => d.slug === slug)) return { to: `/decisions/${slug}` };
  }
  // Anything else points into the repository (source files, the licence).
  return { href: REPO + href.replace(/^(\.\.\/)+/, '').replace(/^\.\//, '') };
};

export function Decisions() {
  const { slug } = useParams();
  const doc = useMemo(() => DOCS.find((d) => d.slug === slug), [slug]);
  useTitle(doc ? stripInline(doc.title) : 'Decisions');
  if (DOCS.length === 0) {
    return <div className="stack"><h1>Decisions</h1><p className="lede">No decision records were found in <code>docs/adr</code> when this site was built.</p></div>;
  }
  if (!doc) return <Navigate to={`/decisions/${DOCS[0].slug}`} replace />;
  const isBugs = doc.slug === 'bugs';
  return (
    <div className="docs">
      <nav className="docs__list" aria-label="Decision records">
        {DOCS.map((d) => (
          <NavLink key={d.slug} to={`/decisions/${d.slug}`}>
            <span>{d.num}</span><span>{stripInline(d.title)}</span>
          </NavLink>
        ))}
      </nav>
      <article className="stack" key={doc.slug} style={{ gap: '1.25rem', minWidth: 0 }}>
        <header className="stack" style={{ gap: '0.5rem' }}>
          {doc.num ? <span className="lesson__count">Decision record {doc.num}</span> : null}
          <h1 className="page-title">{stripInline(doc.title)}</h1>
          {isBugs ? (
            <p className="lede">
              Each of these was found by a test or a measurement, not by reading the code. Several tests were then
              mutation-checked: putting the original bug back makes them fail.
            </p>
          ) : null}
        </header>
        <Markdown blocks={doc.blocks} resolve={resolve} skipTitle={doc.skipTitle} />
        <p className="src">Source: <a href={REPO + doc.source}><code>{doc.source}</code></a>, read when this site was built.</p>
      </article>
    </div>
  );
}
