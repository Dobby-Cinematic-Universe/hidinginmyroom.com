import test from 'node:test';
import assert from 'node:assert/strict';
import { readdir, readFile } from 'node:fs/promises';
import path from 'node:path';
import { fileURLToPath } from 'node:url';
import {
  buildEvidenceIndex,
  citationState,
  claimFamily,
  parseReviewDate,
  parseWikiPage,
  sourceHost,
} from '../../src/lib/wiki/evidence-index.mjs';

const wikiRoot = path.join(path.dirname(fileURLToPath(import.meta.url)), '../../src/content/docs/wiki');

async function readWiki(directory = wikiRoot) {
  const files = {};
  for (const entry of await readdir(directory, { withFileTypes: true })) {
    const full = path.join(directory, entry.name);
    if (entry.isDirectory()) Object.assign(files, await readWiki(full));
    else if (entry.name.endsWith('.mdx')) files[full] = await readFile(full, 'utf8');
  }
  return files;
}

test('review dates, states, hosts and claim families are parsed conservatively', () => {
  assert.equal(parseReviewDate('3 September 2026'), '2026-09-03');
  assert.equal(parseReviewDate('September 2026'), null);
  assert.equal(citationState({ reviewState: 'unverified-research-lead' }), 'unverified-research-lead');
  assert.equal(citationState({ checked: 'true' }), 'primary-media-checked');
  assert.equal(citationState({}), 'source-matched');
  assert.equal(citationState({ reviewState: 'invented-state' }), 'source-matched');
  assert.equal(sourceHost('https://archive.org/download/69999/x.mp4#t=36,71'), 'archive.org/69999');
  assert.equal(sourceHost('https://www.youtube.com/watch?v=abc'), 'youtube.com');
  assert.equal(sourceHost('/wiki/archive/methodology/'), 'This wiki');
  assert.equal(sourceHost(undefined), 'No link');
  assert.equal(claimFamily('HIMR-BLOOD-BUCKET-0012'), 'HIMR-BLOOD-BUCKET');
});

test('page parsing reads multi-line props and skips the illustrative example record', () => {
  const page = parseWikiPage(
    'events/example',
    `---\ntitle: Example Page\n---\n<VerificationBadge\n  status="source-matched"\n  reviewedAt="2 October 2026"\n  note="n"\n/>\n` +
      `<SourceCitation\n  sourceId="a"\n  claimId="HIMR-EX-0001"\n  reviewState="unverified-research-lead"\n  notice="unverified-allegation"\n  warning="w"\n  reviewedAt="4 October 2026"\n/>\n` +
      `<SourceCitation sourceId="example-only" title="t" checked={false}>child</SourceCitation>\n` +
      `<SourceCitation sourceId="b" checked={true} href="https://archive.org/download/699992/b.mp4" />`,
  );
  assert.equal(page.title, 'Example Page');
  assert.equal(page.badgeStatus, 'source-matched');
  assert.equal(page.citations.length, 2);
  assert.equal(page.citations[0].notice, 'unverified-allegation');
  assert.equal(page.citations[1].checked, 'true');
});

test('the published wiki index accounts for every evidence record and links real pages', async () => {
  const files = await readWiki();
  const index = buildEvidenceIndex(files);
  let expected = 0;
  for (const source of Object.values(files)) {
    expected += (source.match(/<SourceCitation\b/g) ?? []).length;
    expected -= (source.match(/<SourceCitation\b[^>]*sourceId="example-only"/g) ?? []).length;
  }
  assert.equal(index.totals.records, expected);
  assert.ok(index.totals.records > 0);
  const stateTotal = Object.values(index.totals.states).reduce((sum, value) => sum + value, 0);
  assert.equal(stateTotal, index.totals.records);
  const slugs = new Set(Object.keys(files).map((file) => path.relative(wikiRoot, file).replace(/\.mdx$/, '')));
  for (const section of index.sections) {
    for (const page of section.pages) {
      assert.ok(slugs.has(page.slug), page.slug);
      assert.equal(page.href, `/wiki/${page.slug}/`);
    }
  }
  for (const host of index.hosts) assert.doesNotMatch(host.host, /[?#=]/, host.host);
});
