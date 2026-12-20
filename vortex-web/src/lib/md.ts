// A small Markdown parser: enough for the ADRs and the README (headings, paragraphs, nested lists, tables,
// fenced code, block quotes, rules). It produces a block tree; components/Markdown.tsx renders it with
// React elements, so no HTML from the documents is ever injected.

export type Block =
  | { t: 'h'; level: number; text: string }
  | { t: 'p'; text: string }
  | { t: 'code'; lang: string; text: string }
  | { t: 'table'; head: string[]; rows: string[][] }
  | { t: 'list'; ordered: boolean; start: number; items: Array<{ text: string; children: Block[] }> }
  | { t: 'quote'; blocks: Block[] }
  | { t: 'hr' };

const ITEM = /^(\s*)([-*+]|\d+[.)])\s+(.*)$/;
const FENCE = /^\s*(```+|~~~+)\s*([\w-]*)\s*$/;
const isRule = (l: string) => /^\s*([-*_])(\s*\1){2,}\s*$/.test(l);
// GFM: a delimiter cell is one or more dashes with optional colons. Requiring a pipe keeps a lone '---' a rule.
const isTableSep = (l: string) => l.includes('|') && /^\s*\|?\s*:?-+:?\s*(\|\s*:?-+:?\s*)*\|?\s*$/.test(l);

export function splitRow(line: string): string[] {
  let s = line.trim();
  if (s.startsWith('|')) s = s.slice(1);
  if (s.endsWith('|') && !s.endsWith('\\|')) s = s.slice(0, -1);
  const cells: string[] = [];
  let cur = '';
  let inCode = false;
  for (let i = 0; i < s.length; i++) {
    const c = s[i];
    if (c === '\\' && s[i + 1] === '|') { cur += '|'; i++; continue; }
    if (c === '`') inCode = !inCode;
    if (c === '|' && !inCode) { cells.push(cur.trim()); cur = ''; continue; }
    cur += c;
  }
  cells.push(cur.trim());
  return cells;
}

export function parseMarkdown(src: string): Block[] {
  return parseLines(src.replace(/\r\n?/g, '\n').split('\n'));
}

function parseLines(lines: string[]): Block[] {
  const out: Block[] = [];
  let i = 0;
  while (i < lines.length) {
    const line = lines[i];
    if (line.trim() === '') { i++; continue; }

    const fence = FENCE.exec(line);
    if (fence) {
      const body: string[] = [];
      i++;
      while (i < lines.length && !(lines[i].trim().startsWith(fence[1]) && lines[i].trim().replace(/[`~]/g, '') === '')) body.push(lines[i++]);
      i++; // closing fence
      out.push({ t: 'code', lang: fence[2] ?? '', text: body.join('\n') });
      continue;
    }

    const h = /^(#{1,6})\s+(.*?)\s*#*\s*$/.exec(line);
    if (h) { out.push({ t: 'h', level: h[1].length, text: h[2] }); i++; continue; }

    if (isRule(line)) { out.push({ t: 'hr' }); i++; continue; }

    if (line.includes('|') && i + 1 < lines.length && isTableSep(lines[i + 1])) {
      const head = splitRow(line);
      const rows: string[][] = [];
      i += 2;
      while (i < lines.length && lines[i].trim() !== '' && lines[i].includes('|')) rows.push(splitRow(lines[i++]));
      out.push({ t: 'table', head, rows });
      continue;
    }

    if (/^\s*>/.test(line)) {
      const body: string[] = [];
      while (i < lines.length && /^\s*>/.test(lines[i])) body.push(lines[i++].replace(/^\s*>\s?/, ''));
      out.push({ t: 'quote', blocks: parseLines(body) });
      continue;
    }

    const first = ITEM.exec(line);
    if (first) {
      const base = first[1].length;
      const ordered = /\d/.test(first[2]);
      const items: Array<{ text: string; children: Block[] }> = [];
      while (i < lines.length) {
        const m = ITEM.exec(lines[i]);
        if (!m || m[1].length !== base || /\d/.test(m[2]) !== ordered) break;
        let text = m[3];
        const body: string[] = [];
        i++;
        // Everything indented deeper than the marker (and blank lines between such lines) belongs to this item.
        while (i < lines.length) {
          const l = lines[i];
          if (l.trim() === '') {
            let j = i + 1;
            while (j < lines.length && lines[j].trim() === '') j++;
            if (j < lines.length && indentOf(lines[j]) > base) { body.push(''); i++; continue; }
            break;
          }
          if (indentOf(l) <= base) break;
          body.push(l);
          i++;
        }
        // Lazy continuation: plain indented lines directly after the item text extend that text.
        while (body.length && body[0].trim() !== '' && !ITEM.test(body[0]) && !FENCE.test(body[0])) text += ' ' + body.shift()!.trim();
        const dedent = Math.min(...body.filter((l) => l.trim() !== '').map(indentOf), Infinity);
        items.push({ text, children: body.length ? parseLines(body.map((l) => l.slice(Number.isFinite(dedent) ? dedent : 0))) : [] });
        while (i < lines.length && lines[i].trim() === '' && i + 1 < lines.length && ITEM.exec(lines[i + 1])?.[1].length === base) i++;
      }
      out.push({ t: 'list', ordered, start: ordered ? parseInt(first[2], 10) : 1, items });
      continue;
    }

    const para: string[] = [];
    while (i < lines.length && lines[i].trim() !== '' && !FENCE.test(lines[i]) && !/^#{1,6}\s/.test(lines[i])
      && !ITEM.test(lines[i]) && !/^\s*>/.test(lines[i]) && !isRule(lines[i])
      && !(lines[i].includes('|') && i + 1 < lines.length && isTableSep(lines[i + 1]))) {
      para.push(lines[i++].trim());
    }
    if (para.length === 0) { para.push(lines[i++].trim()); } // never loop forever on an odd line
    out.push({ t: 'p', text: para.join(' ') });
  }
  return out;
}

function indentOf(l: string): number {
  return l.length - l.trimStart().length;
}

/** Text of the first level-1 heading, or null. */
export function titleOf(blocks: Block[]): string | null {
  const h = blocks.find((b) => b.t === 'h' && b.level === 1);
  return h && h.t === 'h' ? stripInline(h.text) : null;
}

export function stripInline(s: string): string {
  return s.replace(/`([^`]+)`/g, '$1').replace(/\*\*([^*]+)\*\*/g, '$1').replace(/\[([^\]]+)\]\([^)]+\)/g, '$1').replace(/[*_]/g, '');
}

/** The blocks under the first heading whose text matches, up to the next heading of the same or higher level. */
export function sectionUnder(blocks: Block[], match: RegExp): Block[] {
  const start = blocks.findIndex((b) => b.t === 'h' && match.test(b.text));
  if (start < 0) return [];
  const level = (blocks[start] as { level: number }).level;
  const rest = blocks.slice(start + 1);
  const end = rest.findIndex((b) => b.t === 'h' && b.level <= level);
  return end < 0 ? rest : rest.slice(0, end);
}
