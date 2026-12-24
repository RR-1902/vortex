import { Fragment, type ReactNode } from 'react';
import { Link } from 'react-router-dom';
import type { Block } from '../lib/md';

/** Where a link in a document should go: an in-app route, an external URL, or nowhere (render as text). */
export type LinkResolver = (href: string) => { to: string } | { href: string } | null;

const INLINE = /(`[^`]+`)|(\*\*[^*]+?\*\*)|(\[[^\]]+\]\([^)\s]+\))|(<br\s*\/?>)|(\*[^*\s][^*]*?\*)|(\bhttps?:\/\/[^\s)<]+)/g;

export function Inline({ text, resolve }: { text: string; resolve?: LinkResolver }): ReactNode {
  const out: ReactNode[] = [];
  let last = 0;
  let k = 0;
  for (const m of text.matchAll(INLINE)) {
    const i = m.index ?? 0;
    if (i > last) out.push(text.slice(last, i));
    const tok = m[0];
    if (m[1]) out.push(<code key={k++}>{tok.slice(1, -1)}</code>);
    else if (m[2]) out.push(<strong key={k++}><Inline text={tok.slice(2, -2)} resolve={resolve} /></strong>);
    else if (m[3]) {
      const mm = /^\[([^\]]+)\]\(([^)\s]+)\)$/.exec(tok)!;
      out.push(<DocLink key={k++} href={mm[2]} resolve={resolve}><Inline text={mm[1]} resolve={resolve} /></DocLink>);
    } else if (m[4]) out.push(<br key={k++} />);
    else if (m[5]) out.push(<em key={k++}><Inline text={tok.slice(1, -1)} resolve={resolve} /></em>);
    else out.push(<DocLink key={k++} href={tok} resolve={resolve}>{tok}</DocLink>);
    last = i + tok.length;
  }
  if (last < text.length) out.push(text.slice(last));
  return <>{out}</>;
}

function DocLink({ href, resolve, children }: { href: string; resolve?: LinkResolver; children: ReactNode }) {
  const r = resolve ? resolve(href) : /^https?:\/\//.test(href) ? { href } : null;
  if (!r) return <>{children}</>;
  if ('to' in r) return <Link to={r.to}>{children}</Link>;
  return <a href={r.href} rel="noreferrer">{children}</a>;
}

export function Markdown({ blocks, resolve, skipTitle }: { blocks: Block[]; resolve?: LinkResolver; skipTitle?: boolean }) {
  return (
    <div className="md">
      {blocks.map((b, i) => (skipTitle && b.t === 'h' && b.level === 1 ? null : <BlockView key={i} b={b} resolve={resolve} />))}
    </div>
  );
}

function BlockView({ b, resolve }: { b: Block; resolve?: LinkResolver }): ReactNode {
  switch (b.t) {
    case 'h': {
      const Tag = (`h${Math.min(6, Math.max(1, b.level))}`) as 'h1' | 'h2' | 'h3' | 'h4' | 'h5' | 'h6';
      return <Tag><Inline text={b.text} resolve={resolve} /></Tag>;
    }
    case 'p':
      return <p><Inline text={b.text} resolve={resolve} /></p>;
    case 'code':
      return (
        <>
          {b.lang === 'mermaid' ? <span className="fence-label">Diagram source (Mermaid). The Home page draws this pipeline.</span> : null}
          <pre tabIndex={0}><code>{b.text}</code></pre>
        </>
      );
    case 'table':
      return (
        <div className="scroll-x" tabIndex={0} role="region" aria-label="Table">
          <table>
            <thead><tr>{b.head.map((c, i) => <th key={i}><Inline text={c} resolve={resolve} /></th>)}</tr></thead>
            <tbody>
              {b.rows.map((r, i) => (
                <tr key={i}>{b.head.map((_, j) => <td key={j}><Inline text={r[j] ?? ''} resolve={resolve} /></td>)}</tr>
              ))}
            </tbody>
          </table>
        </div>
      );
    case 'list': {
      const items = b.items.map((it, i) => (
        <li key={i}>
          <Inline text={it.text} resolve={resolve} />
          {it.children.map((c, j) => <Fragment key={j}><BlockView b={c} resolve={resolve} /></Fragment>)}
        </li>
      ));
      return b.ordered ? <ol start={b.start}>{items}</ol> : <ul>{items}</ul>;
    }
    case 'quote':
      return <blockquote>{b.blocks.map((c, i) => <BlockView key={i} b={c} resolve={resolve} />)}</blockquote>;
    case 'hr':
      return <hr />;
  }
}
