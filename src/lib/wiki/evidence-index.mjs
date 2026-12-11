// Build-time inventory of the wiki's own evidence records.
//
// The index reads the MDX source of each wiki page and counts its
// <SourceCitation> and <VerificationBadge> props. It reports what the pages
// already declare; it never upgrades a review state or reads any source media.

export const REVIEW_STATES = [
  'primary-media-checked',
  'community-media-checked',
  'corroborated',
  'source-matched',
  'unverified-research-lead',
  'disputed',
];

export const REVIEW_STATE_LABELS = {
  'primary-media-checked': 'Primary media checked',
  'community-media-checked': 'Community repost reviewed',
  corroborated: 'Corroborated',
  'source-matched': 'Source matched',
  'unverified-research-lead': 'Machine-generated lead',
  disputed: 'Sources conflict',
};

export const NOTICE_LABELS = {
  'unverified-allegation': 'Unverified allegation',
  'disputed-allegation': 'Disputed allegation',
  'corroborated-allegation': 'Corroborated allegation',
};

// Illustrative records on the method page are not evidence.
const EXAMPLE_SOURCE_IDS = new Set(['example-only']);

const SECTION_ORDER = ['overview', 'characters', 'eras', 'events', 'archive'];
const SECTION_LABELS = {
  overview: 'Overview & Chronology',
  characters: 'Characters & Figures',
  eras: 'Eras & Locations',
  events: 'Events & Controversies',
  archive: 'Archive & Sources',
};

const MONTHS = [
  'january', 'february', 'march', 'april', 'may', 'june',
  'july', 'august', 'september', 'october', 'november', 'december',
];

function readProp(attributes, name) {
  const pattern = new RegExp(`(?:^|\\s)${name}=(?:"([^"]*)"|'([^']*)'|\\{(true|false)\\})`);
  const match = attributes.match(pattern);
  if (!match) return undefined;
  return match[1] ?? match[2] ?? match[3];
}

function tagAttributes(source, tagName) {
  const results = [];
  // Attribute values may contain ">" inside quotes or braces, so skip over them.
  const pattern = new RegExp(`<${tagName}\\b((?:[^>"'{]|"[^"]*"|'[^']*'|\\{[^}]*\\})*)\\/?>`, 'g');
  for (const match of source.matchAll(pattern)) results.push(match[1]);
  return results;
}

/** @returns {Record<string, number>} */
function emptyStateCounts() {
  return Object.fromEntries(REVIEW_STATES.map((state) => [state, 0]));
}

/** Parse "25 August 2026" into a sortable ISO date; unknown formats return null. */
export function parseReviewDate(value) {
  if (!value) return null;
  const match = value.trim().match(/^(\d{1,2})\s+([A-Za-z]+)\s+(\d{4})$/);
  if (!match) return null;
  const month = MONTHS.indexOf(match[2].toLowerCase());
  if (month < 0) return null;
  return `${match[3]}-${String(month + 1).padStart(2, '0')}-${match[1].padStart(2, '0')}`;
}

export function citationState(citation) {
  if (citation.reviewState && REVIEW_STATES.includes(citation.reviewState)) {
    return citation.reviewState;
  }
  return citation.checked === 'true' ? 'primary-media-checked' : 'source-matched';
}

/** Describe where a cited item is hosted, without exposing paths or query strings. */
export function sourceHost(href) {
  if (!href) return 'No link';
  if (href.startsWith('/') || href.startsWith('#')) return 'This wiki';
  let url;
  try {
    url = new URL(href);
  } catch {
    return 'Unparsed link';
  }
  const host = url.hostname.replace(/^www\./, '');
  if (host === 'archive.org') {
    const [, kind, item] = url.pathname.split('/');
    if ((kind === 'download' || kind === 'details') && item) return `archive.org/${item}`;
    return 'archive.org';
  }
  return host;
}

export function claimFamily(claimId) {
  if (!claimId) return null;
  return claimId.replace(/-\d+$/, '');
}

function sortKey(title) {
  return title.replace(/^[^\p{L}\p{N}]+/u, '').toLocaleLowerCase('en');
}

function pageTitle(source, fallback) {
  const frontmatter = source.match(/^---\n([\s\S]*?)\n---/);
  const title = frontmatter?.[1].match(/^title:\s*(.+)$/m)?.[1]?.trim();
  return title ? title.replace(/^["']|["']$/g, '') : fallback;
}

/**
 * @param {string} slug path below /wiki/, without extension, e.g. "events/onlyfans"
 * @param {string} source raw MDX
 */
export function parseWikiPage(slug, source) {
  const badge = tagAttributes(source, 'VerificationBadge')
    .map((attributes) => ({
      status: readProp(attributes, 'status'),
      reviewedAt: readProp(attributes, 'reviewedAt'),
      hasNote: readProp(attributes, 'note') !== undefined,
    }))
    .find((candidate) => candidate.hasNote || candidate.reviewedAt);
  const citations = tagAttributes(source, 'SourceCitation').map((attributes) => ({
    sourceId: readProp(attributes, 'sourceId'),
    claimId: readProp(attributes, 'claimId'),
    reviewState: readProp(attributes, 'reviewState'),
    checked: readProp(attributes, 'checked'),
    href: readProp(attributes, 'href'),
    reviewedAt: readProp(attributes, 'reviewedAt'),
    notice: readProp(attributes, 'notice'),
  })).filter((citation) => !EXAMPLE_SOURCE_IDS.has(citation.sourceId));
  const section = slug.includes('/') ? slug.split('/')[0] : 'overview';
  return {
    slug,
    href: slug === 'index' ? '/wiki/' : `/wiki/${slug}/`,
    section,
    title: pageTitle(source, slug),
    badgeStatus: badge?.status ?? null,
    badgeReviewedAt: badge?.reviewedAt ?? null,
    citations,
    states: emptyStateCounts(),
    notices: 0,
    records: citations.length,
    checked: 0,
    /** @type {string | null} */
    latestReview: null,
  };
}


/**
 * @param {Record<string, string>} files map of MDX path to raw source
 */
export function buildEvidenceIndex(files) {
  const pages = Object.entries(files)
    .map(([file, source]) => {
      const slug = file.replace(/\\/g, '/').replace(/^.*\/wiki\//, '').replace(/\.mdx?$/, '');
      return parseWikiPage(slug, source);
    })
    .filter((page) => page.slug !== 'index');

  const totals = {
    records: 0,
    pages: pages.length,
    pagesWithRecords: 0,
    states: emptyStateCounts(),
    /** @type {Record<string, number>} */
    notices: {},
  };
  const hosts = new Map();
  const families = new Map();

  for (const page of pages) {
    let latest = parseReviewDate(page.badgeReviewedAt);
    for (const citation of page.citations) {
      const state = citationState(citation);
      page.states[state] += 1;
      totals.states[state] += 1;
      totals.records += 1;
      if (citation.notice) {
        page.notices += 1;
        totals.notices[citation.notice] = (totals.notices[citation.notice] ?? 0) + 1;
      }
      const reviewed = parseReviewDate(citation.reviewedAt);
      if (reviewed && (!latest || reviewed > latest)) latest = reviewed;

      const host = sourceHost(citation.href);
      const hostEntry = hosts.get(host) ?? { host, records: 0, pages: new Set() };
      hostEntry.records += 1;
      hostEntry.pages.add(page.slug);
      hosts.set(host, hostEntry);

      const family = claimFamily(citation.claimId);
      if (family) {
        const familyEntry = families.get(family) ?? { family, records: 0, claims: new Set(), pages: new Map() };
        familyEntry.records += 1;
        familyEntry.claims.add(citation.claimId);
        familyEntry.pages.set(page.slug, page);
        families.set(family, familyEntry);
      }
    }
    page.checked =
      page.states['primary-media-checked'] + page.states['community-media-checked'] + page.states.corroborated;
    page.latestReview = latest;
    if (page.records > 0) totals.pagesWithRecords += 1;
  }

  const sections = SECTION_ORDER.map((section) => ({
    section,
    label: SECTION_LABELS[section],
    pages: pages
      .filter((page) => page.section === section)
      .sort((a, b) => sortKey(a.title).localeCompare(sortKey(b.title))),
  })).filter((section) => section.pages.length > 0);

  return {
    totals,
    sections,
    hosts: [...hosts.values()]
      .map((entry) => ({ host: entry.host, records: entry.records, pages: entry.pages.size }))
      .sort((a, b) => b.records - a.records || a.host.localeCompare(b.host)),
    families: [...families.values()]
      .map((entry) => ({
        family: entry.family,
        records: entry.records,
        claims: entry.claims.size,
        pages: [...entry.pages.values()].map((page) => ({ href: page.href, title: page.title })),
      }))
      .sort((a, b) => a.family.localeCompare(b.family)),
  };
}
