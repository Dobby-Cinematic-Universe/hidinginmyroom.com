import { readdirSync, readFileSync } from 'node:fs';
import path from 'node:path';

// Builds the wiki part of the Starlight sidebar from page frontmatter.
//
// Pages stay in their existing directories (so no URL changes), and each page
// can opt into a sidebar group with a top-level `wikiSection:` frontmatter key.
// A page without one falls into its directory's default group, which keeps new
// pages visible without anyone having to edit this file.

export const WIKI_DIRECTORIES = ['overview', 'characters', 'eras', 'events', 'archive'];

export const DEFAULT_SECTION = {
  overview: 'overview',
  characters: 'community',
  eras: 'eras',
  events: 'daily-life',
  archive: 'archive',
};

// Group layout, top to bottom. `key` matches `wikiSection` values.
export const WIKI_SIDEBAR_LAYOUT = [
  { label: 'Overview & Chronology', key: 'overview' },
  {
    label: 'People',
    items: [
      { label: 'Partners & Relationship Figures', key: 'partners' },
      { label: 'Family, Pets & Workplaces', key: 'family' },
      { label: 'Community & Guests', key: 'community' },
    ],
  },
  { label: 'Year by Year', key: 'years' },
  { label: 'Eras & Places', key: 'eras' },
  { label: 'Controversies & Source Reviews', key: 'controversies' },
  { label: 'Relationships & Dating', key: 'relationships' },
  { label: 'Work, Money & Platforms', key: 'work' },
  { label: 'Videos & Series', key: 'videos' },
  { label: 'More Topics: Daily Life & Opinions', key: 'daily-life', collapsed: true },
  {
    label: 'Archive & Sources',
    collapsed: true,
    items: [
      { label: 'Method & Source Maps', key: 'archive' },
      { label: 'Video & Stream Catalogues', key: 'catalogues', collapsed: true },
    ],
  },
];

function topLevelValue(frontmatter, key) {
  const match = frontmatter.match(new RegExp(`^${key}:\\s*(.+?)\\s*$`, 'm'));
  return match ? match[1].replace(/^['"]|['"]$/g, '') : undefined;
}

function sidebarBlock(frontmatter) {
  const match = frontmatter.match(/^sidebar:\s*\n((?:[ \t]+.*\n?)*)/m);
  return match ? match[1] : '';
}

export function readWikiPage(directory, fileName, source) {
  const frontmatter = source.match(/^---\r?\n([\s\S]*?)\r?\n---/)?.[1] ?? '';
  const sidebar = sidebarBlock(frontmatter);
  const order = Number(sidebar.match(/^\s+order:\s*([-\d.]+)/m)?.[1]);
  return {
    slug: `wiki/${directory}/${fileName.replace(/\.mdx?$/, '')}`,
    fileName,
    order: Number.isFinite(order) ? order : Number.POSITIVE_INFINITY,
    hidden: /^\s+hidden:\s*true\s*$/m.test(sidebar),
    section: topLevelValue(frontmatter, 'wikiSection') ?? DEFAULT_SECTION[directory],
  };
}

export function collectWikiPages(docsRoot) {
  const pages = [];
  for (const directory of WIKI_DIRECTORIES) {
    const dir = path.join(docsRoot, 'wiki', directory);
    for (const fileName of readdirSync(dir).sort()) {
      if (!/\.mdx?$/.test(fileName)) continue;
      pages.push(readWikiPage(directory, fileName, readFileSync(path.join(dir, fileName), 'utf8')));
    }
  }
  return pages;
}

function directoryRank(slug) {
  return WIKI_DIRECTORIES.indexOf(slug.split('/')[1]);
}

export function buildWikiSidebar(pages, layout = WIKI_SIDEBAR_LAYOUT) {
  const known = new Set();
  const walk = (nodes) => nodes.forEach((n) => (n.key ? known.add(n.key) : walk(n.items)));
  walk(layout);
  const unknown = pages.filter((p) => !known.has(p.section));
  if (unknown.length) {
    throw new Error(
      `Unknown wikiSection value(s): ${unknown.map((p) => `${p.slug} → ${p.section}`).join(', ')}`,
    );
  }
  const visible = pages.filter((p) => !p.hidden);
  const render = (node) => {
    const group = { label: node.label };
    if (node.collapsed) group.collapsed = true;
    if (node.key) {
      group.items = visible
        .filter((p) => p.section === node.key)
        .sort(
          (a, b) =>
            directoryRank(a.slug) - directoryRank(b.slug) ||
            a.order - b.order ||
            a.fileName.localeCompare(b.fileName),
        )
        .map((p) => ({ slug: p.slug }));
    } else {
      group.items = node.items.map(render).filter((g) => g.items.length);
    }
    return group;
  };
  return layout.map(render).filter((g) => g.items.length);
}
