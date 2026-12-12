import test from 'node:test';
import assert from 'node:assert/strict';
import { fileURLToPath } from 'node:url';
import { buildWikiSidebar, collectWikiPages, readWikiPage } from '../wiki-sidebar.mjs';

const docsRoot = fileURLToPath(new URL('../../src/content/docs', import.meta.url));

test('reads order, hidden and wikiSection from frontmatter', () => {
  const page = readWikiPage(
    'events',
    'sample.mdx',
    '---\ntitle: "Sample: a page"\nsidebar:\n  order: 6.5\n  hidden: true\nwikiSection: videos\n---\n\nBody\n',
  );
  assert.deepEqual(page, {
    slug: 'wiki/events/sample',
    fileName: 'sample.mdx',
    order: 6.5,
    hidden: true,
    section: 'videos',
  });
});

test('untagged pages fall back to their directory default', () => {
  assert.equal(readWikiPage('events', 'x.mdx', '---\ntitle: X\n---\n').section, 'daily-life');
  assert.equal(readWikiPage('archive', 'x.mdx', '---\ntitle: X\n---\n').section, 'archive');
});

test('groups are ordered by sidebar order and hidden pages are dropped', () => {
  const pages = [
    readWikiPage('events', 'b.mdx', '---\nsidebar:\n  order: 2\nwikiSection: work\n---\n'),
    readWikiPage('events', 'a.mdx', '---\nsidebar:\n  order: 1\nwikiSection: work\n---\n'),
    readWikiPage('events', 'c.mdx', '---\nsidebar:\n  hidden: true\nwikiSection: work\n---\n'),
  ];
  const [work] = buildWikiSidebar(pages, [{ label: 'Work', key: 'work' }]);
  assert.deepEqual(work.items, [{ slug: 'wiki/events/a' }, { slug: 'wiki/events/b' }]);
});

test('an unknown wikiSection fails loudly', () => {
  const pages = [readWikiPage('events', 'a.mdx', '---\nwikiSection: nope\n---\n')];
  assert.throws(() => buildWikiSidebar(pages), /Unknown wikiSection/);
});

test('every real wiki page lands in exactly one sidebar group', () => {
  const pages = collectWikiPages(docsRoot);
  const slugs = [];
  const walk = (items) => items.forEach((i) => (i.slug ? slugs.push(i.slug) : walk(i.items)));
  walk(buildWikiSidebar(pages));
  const expected = pages.filter((p) => !p.hidden).map((p) => p.slug).sort();
  assert.deepEqual([...slugs].sort(), expected);
  assert.equal(new Set(slugs).size, slugs.length);
});
