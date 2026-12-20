import { describe, expect, it } from 'vitest';
import { parseMarkdown, sectionUnder, splitRow, titleOf } from './md';

describe('markdown parser', () => {
  it('parses headings, paragraphs and rules', () => {
    const b = parseMarkdown('# Title\n\nfirst line\nsecond line\n\n---\n\n## Next');
    expect(b).toEqual([
      { t: 'h', level: 1, text: 'Title' },
      { t: 'p', text: 'first line second line' },
      { t: 'hr' },
      { t: 'h', level: 2, text: 'Next' },
    ]);
    expect(titleOf(b)).toBe('Title');
  });

  it('keeps fenced code verbatim, whatever the language', () => {
    const b = parseMarkdown('```mermaid\nflowchart LR\n  A --> B\n```\nafter');
    expect(b[0]).toEqual({ t: 'code', lang: 'mermaid', text: 'flowchart LR\n  A --> B' });
    expect(b[1]).toEqual({ t: 'p', text: 'after' });
  });

  it('parses tables, including pipes inside code and escaped pipes', () => {
    const b = parseMarkdown('| A | B |\n| :--- | ---: |\n| `x | y` | 1 \\| 2 |\n| c | d |\n\ntext');
    expect(b[0]).toEqual({ t: 'table', head: ['A', 'B'], rows: [['`x | y`', '1 | 2'], ['c', 'd']] });
    expect(splitRow('| a | b |')).toEqual(['a', 'b']);
  });

  it('accepts a one-dash delimiter cell, and does not mistake a rule for a table', () => {
    const b = parseMarkdown('| # | Finding |\n| - | :--- |\n| 1 | x |');
    expect(b[0]).toEqual({ t: 'table', head: ['#', 'Finding'], rows: [['1', 'x']] });
    expect(parseMarkdown('a | b\n---\nc')).toEqual([{ t: 'p', text: 'a | b' }, { t: 'hr' }, { t: 'p', text: 'c' }]);
  });

  it('parses nested lists and continuation lines', () => {
    const b = parseMarkdown('- one\n  continues\n- two\n  - inner a\n  - inner b\n- three\n\n1. first\n2. second');
    expect(b).toHaveLength(2);
    const ul = b[0];
    if (ul.t !== 'list') throw new Error('expected list');
    expect(ul.ordered).toBe(false);
    expect(ul.items.map((i) => i.text)).toEqual(['one continues', 'two', 'three']);
    const inner = ul.items[1].children[0];
    expect(inner.t === 'list' && inner.items.map((i) => i.text)).toEqual(['inner a', 'inner b']);
    expect(b[1].t === 'list' && b[1].ordered).toBe(true);
  });

  it('parses block quotes', () => {
    const b = parseMarkdown('> quoted\n> text\n\nplain');
    expect(b[0]).toEqual({ t: 'quote', blocks: [{ t: 'p', text: 'quoted text' }] });
  });

  it('extracts a section by heading', () => {
    const b = parseMarkdown('# T\n## A\na1\n### sub\na2\n## B\nb1');
    expect(sectionUnder(b, /^A$/)).toEqual([{ t: 'p', text: 'a1' }, { t: 'h', level: 3, text: 'sub' }, { t: 'p', text: 'a2' }]);
    expect(sectionUnder(b, /missing/)).toEqual([]);
  });

  it('does not hang on unterminated fences or odd input', () => {
    expect(parseMarkdown('```\nnever closed')).toEqual([{ t: 'code', lang: '', text: 'never closed' }]);
    expect(parseMarkdown('|\n')).toEqual([{ t: 'p', text: '|' }]);
  });
});
