'use strict';
// Fork Inbox poller.
// Looks at the Notion "Fork Inbox" list. For every row that is Queued (or has no Status yet) it files a
// request into the private fork pipeline (a GitHub issue, which the existing "Fork Inbox" workflow handles)
// and marks the row Working. The pipeline writes progress and the final result back into the same row.
// No AI is used here.

const NOTION = 'https://api.notion.com/v1';
const { NOTION_TOKEN, NOTION_INBOX_DATABASE_ID: DB, GH_PAT } = process.env;
const TARGET_REPO = process.env.TARGET_REPO || 'IAmAbhijeetRaut/notion-fork-sync';
const MAX_LINKS = 20;
const SETTLE_MS = 30 * 1000;          // ignore rows edited in the last 30 seconds (a form row is complete at once; this covers typing in the table)
const STUCK_MS = 25 * 60 * 1000;      // a row that stays Working this long is reported as failed
const sleep = (ms) => new Promise(r => setTimeout(r, ms));

async function request(url, opts = {}, tries = 4) {
  for (let i = 1; ; i++) {
    try {
      const res = await fetch(url, { ...opts, signal: AbortSignal.timeout(30000) });
      if ((res.status === 429 || res.status >= 500) && i < tries) { await sleep(1000 * 2 ** i); continue; }
      return res;
    } catch (e) {
      if (i >= tries) throw e;
      await sleep(1000 * 2 ** i);
    }
  }
}
const notion = (p, opts = {}) => request(NOTION + p, {
  ...opts,
  headers: { 'Authorization': `Bearer ${NOTION_TOKEN}`, 'Notion-Version': '2022-06-28', 'Content-Type': 'application/json' }
});
const github = (p, opts = {}) => request(`https://api.github.com${p}`, {
  ...opts,
  headers: { 'Authorization': `Bearer ${GH_PAT}`, 'Accept': 'application/vnd.github+json', 'User-Agent': 'fork-inbox-poller', 'Content-Type': 'application/json' }
});

const rt = (text) => ({ rich_text: text ? [{ type: 'text', text: { content: String(text).slice(0, 1900) } }] : [] });
const plain = (arr) => (arr || []).map(x => x.plain_text || '').join('');
// The links live in the "GitHub links" box; anything typed into the title is read as well, so older rows still work.
const rowText = (row) => `${plain(row.properties['GitHub links']?.rich_text)}\n${plain(row.properties.Request?.title)}`.trim();
const hasTitle = (row) => plain(row.properties.Request?.title).trim().length > 0;
// A short readable title such as "unsloth, hindsight +3" so the list stays easy to scan.
const summaryTitle = (urls) => {
  const names = urls.map(u => u.split('/').pop());
  const shown = names.slice(0, 3).join(', ');
  return `${shown}${names.length > 3 ? ` +${names.length - 3}` : ''}`.slice(0, 180);
};
const titleProp = (text) => ({ title: [{ type: 'text', text: { content: text } }] });

const NOT_REPO_OWNERS = new Set(['topics', 'orgs', 'sponsors', 'settings', 'features', 'marketplace', 'apps', 'collections', 'trending', 'login', 'about', 'pricing', 'explore', 'search', 'notifications', 'issues', 'pulls', 'new', 'join', 'enterprise', 'readme', 'security', 'codespaces', 'copilot']);

// Forgiving on purpose: finds every github.com/owner/repo (also git@github.com:owner/repo.git, www., http://),
// ignoring commas, brackets, quotes, numbering, extra paths such as /tree/main and trailing punctuation.
function parseLinks(text) {
  const out = new Map();
  const re = /github\.com[\/:]([A-Za-z0-9_.-]+)\/([A-Za-z0-9_.-]+)/g;
  let m;
  while ((m = re.exec(text || '')) !== null) {
    const owner = m[1], name = m[2].replace(/\.git$/i, '').replace(/\.+$/, '');
    if (NOT_REPO_OWNERS.has(owner.toLowerCase())) continue;
    if (!/^[A-Za-z0-9]/.test(owner) || !/^[A-Za-z0-9_]/.test(name)) continue;
    const key = `${owner}/${name}`.toLowerCase();
    if (!out.has(key)) out.set(key, `https://github.com/${owner}/${name}`);
  }
  return out; // key -> clean url
}

async function queryRows(filter) {
  const rows = [];
  let cursor;
  for (;;) {
    const res = await notion(`/databases/${DB}/query`, { method: 'POST', body: JSON.stringify({ page_size: 50, filter, ...(cursor ? { start_cursor: cursor } : {}) }) });
    if (!res.ok) throw new Error(`Notion returned ${res.status} reading the Fork Inbox: ${(await res.text()).slice(0, 160)}`);
    const j = await res.json();
    rows.push(...j.results);
    if (!j.has_more) break;
    cursor = j.next_cursor;
  }
  return rows;
}
const patchRow = (id, properties) => notion(`/pages/${id}`, { method: 'PATCH', body: JSON.stringify({ properties }) });

async function pollOnce() {
  if (!NOTION_TOKEN || !DB || !GH_PAT) throw new Error('Missing NOTION_TOKEN, NOTION_INBOX_DATABASE_ID or GH_PAT');

  // 1) rows that are still Working: remember their links (so the same link is not sent twice) and rescue stuck ones
  const working = await queryRows({ property: 'Status', select: { equals: 'Working' } });
  const inProgress = new Set();
  for (const row of working) {
    for (const key of parseLinks(rowText(row)).keys()) inProgress.add(key);
    if (Date.now() - new Date(row.last_edited_time).getTime() > STUCK_MS) {
      await patchRow(row.id, {
        'Status': { select: { name: 'Failed' } },
        'Result': rt('This request did not report back within 25 minutes. Set Status to Queued to try again.')
      });
      console.log('A stuck row was marked Failed.');
    }
  }

  // 2) new rows
  const queued = await queryRows({ or: [{ property: 'Status', select: { is_empty: true } }, { property: 'Status', select: { equals: 'Queued' } }] });
  queued.sort((a, b) => new Date(a.created_time) - new Date(b.created_time));
  const seenThisRun = new Map(); // key -> row id that took it
  let sent = 0, answered = 0;

  for (const row of queued) {
    const text = rowText(row);
    if (!text.trim()) continue;                                                          // blank row, nothing to do yet
    if (Date.now() - new Date(row.last_edited_time).getTime() < SETTLE_MS) continue;     // still being edited
    const links = parseLinks(text);

    if (!links.size) {
      await patchRow(row.id, { 'Status': { select: { name: 'Failed' } }, ...(hasTitle(row) ? {} : { 'Request': titleProp('No GitHub link found') }), 'Result': rt('No GitHub repo link found. Paste links like https://github.com/owner/repo (one or many, any separators).') });
      answered++; continue;
    }
    const oldTitle = plain(row.properties.Request?.title).trim();
    const autoTitle = !oldTitle || /github\.com/i.test(oldTitle) || /^new submission$/i.test(oldTitle);   // Notion names form rows "New submission"
    const title = autoTitle ? { 'Request': titleProp(summaryTitle([...links.values()])) } : {};

    // a link that is already in another queued row, or is still being processed, is not sent twice
    const fresh = [];
    const dupes = [];
    for (const [key, url] of links) {
      if (inProgress.has(key) || (seenThisRun.has(key) && seenThisRun.get(key) !== row.id)) dupes.push(url);
      else { fresh.push(url); seenThisRun.set(key, row.id); }
    }
    if (!fresh.length) {
      await patchRow(row.id, { ...title, 'Status': { select: { name: 'Already forked' } }, 'Progress': rt('Nothing new to do'), 'Result': rt(`These links are already in another row that is queued or being processed:\n${dupes.join('\n')}`) });
      answered++; continue;
    }

    const used = fresh.slice(0, MAX_LINKS);
    const extra = fresh.length - used.length;
    const org = row.properties.Organization?.select?.name || 'Let AI decide';
    const body = `<!-- notion-row:${row.id} -->\n### Repo link(s)\n\n${used.join('\n')}\n\n### Send to organization\n\n${org}\n\n### Your note (optional)\n\n_No response_\n`;
    const res = await github(`/repos/${TARGET_REPO}/issues`, { method: 'POST', body: JSON.stringify({ title: 'Fork repo (from Notion)', labels: ['fork-request'], body }) });
    if (!res.ok) {
      await patchRow(row.id, { 'Status': { select: { name: 'Failed' } }, 'Result': rt(`Could not send the request to GitHub (HTTP ${res.status}). Set Status to Queued to try again.`) });
      answered++; continue;
    }
    const notes = [];
    if (dupes.length) notes.push(`${dupes.length} link(s) skipped because they are in another row.`);
    if (extra > 0) notes.push(`Only the first ${MAX_LINKS} links were sent; add the other ${extra} in a new row.`);
    await patchRow(row.id, {
      ...title,
      'Status': { select: { name: 'Working' } },
      'Progress': rt(`0 of ${used.length} links done`),
      'Result': rt(notes.join(' '))
    });
    sent++;
    await sleep(400);
  }
  console.log(`Fork Inbox poll: ${queued.length} queued row(s), ${sent} sent, ${answered} answered directly.`);
}

// GitHub's own timer is slow and unreliable, so one run keeps checking every 45 seconds for POLL_FOR_MINUTES
// (the schedule only has to start a new run once an hour). With POLL_FOR_MINUTES unset it checks just once.
(async () => {
  const minutes = Number(process.env.POLL_FOR_MINUTES || 0);
  const until = Date.now() + minutes * 60 * 1000;
  let failures = 0;
  for (;;) {
    try { await pollOnce(); failures = 0; }
    catch (e) {
      console.error(e.message);
      if (!minutes || ++failures >= 5) process.exit(1);   // a one-off hiccup is retried; repeated failures fail the run
    }
    if (Date.now() + 45000 >= until) break;
    await sleep(45000);
  }
})();
