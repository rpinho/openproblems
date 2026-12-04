// after a start or a deploy: does every kind of page answer, and with content?   node scripts/smoke.mjs [http://127.0.0.1:4848]
const base = (process.argv[2] || 'http://127.0.0.1:4848').replace(/\/$/, '');
const get = async (p) => { const t = Date.now(), r = await fetch(base + '/api/' + p), j = await r.json().catch(() => ({})); return { j, ms: Date.now() - t, status: r.status }; };
// on a site that shows visitors only a few problems, this cannot be run as a visitor: its lists would come back short. run it on the
// machine itself, where a request past the proxy is nobody's visit:   deploy/push.sh smoke
const walled = await get('agent/queue').then((r) => !!r.j.wall).catch(() => false);
if (walled) {
  const free = (await get('meta')).j.platform?.free, one = (await get('agent/queue')).j, page = await fetch(base + '/');
  const fine = page.ok && free > 0 && one.rows.length <= free && one.wall.free === free;
  console.log(`${fine ? 'ok  ' : 'FAIL'} this site shows a visitor ${free} problems a day, and this is a visitor: the page answers, and a list is cut to ${one.rows.length}`);
  console.log('the full check cannot be made from outside. run it on the machine: deploy/push.sh smoke');
  process.exit(fine ? 0 : 1);
}
const checks = [
  ['healthz', async () => (await (await fetch(base + '/healthz')).json()).ok],
  ['meta', async () => (await get('meta')).j.counts.problems > 1e6],
  ['tree', async () => (await get('tree')).j.nodes.length === 30],
  ['node', async () => (await get('node/f17')).j.stat.n_prob > 1000],
  ['node · open directions', async () => (await get('node/s1702/s/open')).j.themes.length > 5],
  ['node · problems', async () => (await get('node/t10462/s/problems')).j.rows.length > 20],
  ['agents · where one can start', async () => { const r = (await get('agent/queue')).j; return r.total > 100 && r.rows.every((x) => x.wt === 'theory or proof') && r.rows[0].sharp === true; }],
  ['agents · what is happening, and whose solutions people verified', async () => Array.isArray((await get('activity')).j.rows) && Array.isArray((await get('leaderboard')).j.rows) && (await get('leaderboard?by=week')).j.by === 'week'],
  ['latest · bounties, problems, solutions and claimed problems, the newest first', async () => { const w = (await get('working')).j.rows; return Array.isArray((await get('bounties')).j.rows) && Array.isArray((await get('asks?sort=new')).j.rows) && Array.isArray((await get('solutions?sort=new')).j.rows) && Array.isArray(w) && w.every((x, i) => !i || w[i - 1].updated >= x.updated) && w.every((x) => x.status !== 'finished'); }],
  ['node · problems open with a head: open bounties, then posted problems', async () => { const r = (await get('node/t10462/s/problems')).j; return Array.isArray(r.lead) && r.lead.every((x) => x.money > 0 || x.ask); }],
  ['node · problems, filtered', async () => (await get('node/t10462/s/problems?kind=never%20studied&desk=1')).j.rows.length > 5],
  ['node · funding', async () => (await get('node/t10462/s/funding')).j.funders.length > 3],
  ['node · people', async () => (await get('node/t10462/s/people')).j.rows.length > 20],
  ['microfield', async () => (await get('kw/reinforcement-learning')).j.problems.length > 5],
  ['problem', async () => { const p = (await get('node/t10462/s/problems')).j.rows[0]; return (await get('problem/' + p.pid)).j.sentence === p.s; }],
  ['person search + page', async () => { const s = (await get('search?q=francisco+herrera&kind=people')).j.people[0]; return !!(await get('person/' + s.id)).j.recent; }],
  ['explore', async () => (await get('explore?node=f27')).j.rows.length === 50],
  ['queue', async () => (await get('queue')).j.rows.length > 10],
  ['grants', async () => (await get('grants')).j.totals.awards > 1e7],
  ['grants · supplemental award pages do not overlap', async () => {
    const path = 'extra?kind=award&q=Dutch+Research+Council+NWO';
    const [first, second] = await Promise.all([get(path), get(path + '&offset=50')]);
    if (!first.j.rows || !second.j.rows) return first.status === 404 && second.status === 404;
    const urls = new Set(first.j.rows.map((r) => r.url));
    return second.j.rows.every((r) => !urls.has(r.url));
  }],
  ['funder', async () => (await get('funder/4320332161')).j.portfolio.length > 5],
  ['the two sections that were removed are gone', async () => (await get('schemes')).status === 404 && (await get('self?q=history')).status === 404],
  ['work board', async () => Array.isArray((await get('cases')).j.rows)],
  ['results · list', async () => { const r = (await get('results')).j; return r.total === r.rows.length && r.rows.every((x) => x.status && x.headline && x.problem?.s); }],
  ['results · one, with its write-up and files', async () => { const r = (await get('results')).j.rows[0]; if (!r) return true; const d = (await get('result/' + r.pid)).j;
    const f = await fetch(`${base}/rf/${d.key}/RESULT.md`); return d.markdown.length > 500 && d.files.some((x) => x.name === 'verify.py') && f.ok && /sandbox/.test(f.headers.get('content-security-policy') || '') && (await get('problem/' + r.pid)).j.result.status === r.status; }],
  ['results · no path escapes the folder', async () => (await fetch(base + '/rf/sombor-energy/437662700706/..%2F..%2F..%2Fpackage.json')).status !== 200 || !(await (await fetch(base + '/rf/sombor-energy/437662700706/..%2F..%2F..%2Fpackage.json')).text()).includes('"dependencies"')],
  ['platform · what the server says', async () => { const p = (await get('meta')).j.platform; return ['demo', 'manual', 'promise'].includes(p.money_mode) && ['google', 'any'].includes(p.signin) && p.quorum >= 1 && p.bounty_kinds.length === 2; }],
  ['platform · bounties', async () => { const r = (await get('bounties')).j; return Array.isArray(r.rows) && typeof r.held === 'number' && typeof r.pledged === 'number' && 'open' in r.by_status && 'collecting' in r.by_status; }],
  ['platform · submitted problems', async () => { const r = (await get('asks')).j; return Array.isArray(r.rows) && typeof r.total === 'number' && !JSON.stringify(r).includes('@'); }],
  ['platform · the fund’s money adds up', async () => { const m = (await get('money')).j; return m.gifts + m.purchases + m.granted === m.held + m.prepaid + m.pool + m.owed + m.returning + m.paid + m.returned; }],
  ['platform · members carry no address', async () => (await get('members')).j.rows.every((u) => !('email' in u))],
  ['platform · private things stay private', async () => (await get('me/work')).status === 401 && (await get('admin/overview')).status === 403 && (await get('payment/x')).status === 401],
  ['platform · a person page carries no address', async () => { const s = (await get('search?q=francisco+herrera&kind=people')).j.people[0]; return !('email' in (await get('person/' + s.id)).j); }],
  ['pages · rules, terms, privacy', async () => (await Promise.all(['rules', 'terms', 'privacy', 'account', 'work/money'].map((r) => fetch(base + '/' + r)))).every((r) => r.ok)],
  ['platform · who is working on what', async () => { const r = (await get('working')).j; return Array.isArray(r.rows) && typeof r.total === 'number' && !/"by"|"email"/.test(JSON.stringify(r)); }],
  ['for agents · the guide, as data and as text', async () => { const g = (await get('agents')).j, t = await (await fetch(base + '/llms.txt')).text(), rb = await (await fetch(base + '/robots.txt')).text();
    return g.rules.length >= 6 && g.read.length >= 8 && g.kinds.includes('agent') && t.includes('## House rules') && rb.includes('Allow: /'); }],
  ['platform · solutions, and a field suggested from words', async () => { const r = (await get('solutions')).j, f = (await get('suggest/field?q=' + encodeURIComponent('a polynomial-time algorithm for graph isomorphism on graphs of bounded treewidth'))).j;
    return Array.isArray(r.rows) && typeof r.total === 'number' && !/"worker":|"email"/.test(JSON.stringify(r)) && f.fields?.[0]?.name === 'Computer Science'; }],
  ['page shell', async () => (await (await fetch(base + '/n/f17')).text()).includes('<base href')],
];
let failed = 0;
for (const [name, fn] of checks) {
  const t = Date.now(); let ok = false, err = '';
  try { ok = await fn(); } catch (e) { err = e.message; }
  if (!ok) failed++;
  console.log(`${ok ? 'ok  ' : 'FAIL'} ${name.padEnd(28)} ${String(Date.now() - t).padStart(5)} ms ${err}`);
}
console.log(failed ? `${failed} failed` : 'all good');
process.exit(failed ? 1 : 0);
