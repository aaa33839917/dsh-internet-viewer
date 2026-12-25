// internet-viewer — multi-channel search + full-page reader
// + multi-channel research toolkit (http_request / github_search / csdn_search
// / archive_lookup / image mode / SERP clean parsing).
//
// Tools:
//  - bing_search: scrape cn.bing.com as a browser client (session cookies,
//    full browser headers, RSS fallback, filler detection + retry). Results
//    are NUMBERED; every response carries a structured `status`
//    (ok | filler | empty | rate_limited | error), `related_searches`,
//    a `search_id` for bing_open, per-result overlap scores, a session-level
//    circuit breaker (`session_degraded`), and a short-TTL query cache.
//    `type: "image"` switches to Bing image search (image_url + source page).
//  - bing_open: fetch the full readable text of a page — by `url` (primary),
//    `index` (last search) or `search_id` + `index`. Long pages are paged with
//    `offset`. Detects JS shells (`js_required`), anti-bot checkpoint pages
//    (`blocked`) and captcha pages (`captcha`); 0-char extractions never
//    return as success. github blob URLs are auto-normalized to raw.
//    Baidu / Sogou / 360 SERP URLs get a dedicated clean parser that returns
//    structured entries + related searches instead of raw boilerplate.
//  - csdn_search: native CSDN SERP entry via JSON API,
//    with related searches and captcha-aware structured status.
//  - github_search: GitHub REST API wrapper (repositories / issues / users),
//    optional GITHUB_TOKEN.
//  - http_request: raw HTTP probe (method / headers / body / timeouts) for
//    JSON APIs and endpoint debugging, parallel to the readable-text pipeline.
//  - archive_lookup: Wayback Machine CDX timeline + optional snapshot text.
//
//  - ddg_search: DuckDuckGo via server-rendered html/lite endpoints — the
//    infrastructure-independent second web channel (no shared risk-control or
//    zh-market localization with cn.bing.com), same status/search_id contract.
//  - code_search: line-level code search across public repos via the grep.app
//    JSON API (no key), below github_search's repo/issue granularity.
//
// Zero-dependency CommonJS, registered as raw ToolDefinitions on the host
// `tools` registry. Feedback-driven rewrite (bing_search_open_feedback.md;
// v8 per FEEDBACK-2026-08-31.md).

const DEFAULT_COUNT = 10
const MAX_COUNT = 50
const SEARCH_TIMEOUT_MS = 20000
const OPEN_TIMEOUT_MS = 25000
const COOKIE_TTL_MS = 30 * 60 * 1000
const MAX_FETCH_BYTES = 8 * 1024 * 1024
const DEFAULT_MAX_CHARS = 20000
const MAX_MAX_CHARS = 100000
const MAX_REDIRECTS = 5
const CACHE_TTL_MS = 180000
const SEARCH_LOG_CAP = 24
const FILLER_STREAK_LIMIT = 3
const ERROR_STREAK_LIMIT = 5

// node builtins for the allowInsecureTls fallback channel (still zero deps).
const httpsMod = require('node:https')
const zlibMod = require('node:zlib')

const BROWSER_HEADERS = {
  'User-Agent':
    'Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/126.0.0.0 Safari/537.36 Edg/126.0.0.0',
  Accept: 'text/html,application/xhtml+xml,application/xml;q=0.9,image/avif,image/webp,*/*;q=0.8',
  'Accept-Language': 'zh-CN,zh;q=0.9,en;q=0.8',
  'Accept-Encoding': 'gzip, deflate, br',
  'Cache-Control': 'no-cache',
  'sec-fetch-site': 'same-origin',
  'sec-fetch-mode': 'navigate',
  'sec-fetch-dest': 'document',
  'Upgrade-Insecure-Requests': '1',
  Referer: 'https://cn.bing.com/',
}

/** Headers for opening ARBITRARY pages (cross-site: no Referer, neutral fetch hints). */
const OPEN_HEADERS = {
  'User-Agent': BROWSER_HEADERS['User-Agent'],
  Accept: 'text/html,application/xhtml+xml,application/xml;q=0.9,*/*;q=0.8',
  'Accept-Language': BROWSER_HEADERS['Accept-Language'],
  'Accept-Encoding': BROWSER_HEADERS['Accept-Encoding'],
}

/**
 * Accept-Language per market (v7.0.4 P1-2): the request language must agree
 * with mkt, or cn.bing.com keeps answering through its zh localization path
 * (the "John Smith Legacy → 百度百科 'john'" hijack). zh-CN keeps the
 * historical header verbatim so the zh regression surface stays zero.
 */
function acceptLanguageFor(mkt) {
  if (mkt === 'zh-CN') return BROWSER_HEADERS['Accept-Language']
  const base = String(mkt).split('-')[0].toLowerCase()
  const parts = [mkt]
  if (base !== mkt.toLowerCase()) parts.push(`${base};q=0.9`)
  if (base !== 'en') parts.push('en;q=0.8')
  return parts.join(',')
}

/**
 * Pure request builder for one Bing web search (v7.0.4 P1-2): setlang follows
 * mkt, non-Chinese markets carry ensearch=1. Exported for offline regression
 * (the mkt=zh-CN output is byte-identical to v7.0.3).
 */
function buildSearchRequest(host, query, count, mkt, opts) {
  const safeMkt = /^[a-z]{2}-[A-Z]{2}$/.test(String(mkt)) ? mkt : 'zh-CN'
  const qs = new URLSearchParams({ q: query, count: String(count), mkt: safeMkt, setlang: safeMkt })
  const nonZh = safeMkt.toLowerCase().startsWith('zh') === false
  const ensearch = nonZh === true || (opts !== undefined && opts.ensearch === true)
  if (ensearch === true) qs.set('ensearch', '1')
  const headers = { ...BROWSER_HEADERS, 'Accept-Language': acceptLanguageFor(safeMkt) }
  return { url: `https://${host}/search?${qs.toString()}`, headers, safeMkt, ensearch }
}

// --- session cookie jar (per-mount module state) ---
let cookieJar = null
let cookieAt = 0

async function sessionCookies() {
  if (cookieJar !== null && Date.now() - cookieAt < COOKIE_TTL_MS) return cookieJar
  try {
    const headers = { ...BROWSER_HEADERS }
    delete headers.Referer
    const res = await fetch('https://cn.bing.com/', {
      headers,
      redirect: 'follow',
      signal: AbortSignal.timeout(10000),
    })
    const set = typeof res.headers.getSetCookie === 'function' ? res.headers.getSetCookie() : []
    const pairs = set.map((c) => c.split(';')[0]).filter((c) => c !== '' && c.includes('='))
    cookieJar = pairs.join('; ')
  } catch {
    cookieJar = cookieJar === null ? '' : cookieJar
  }
  cookieAt = Date.now()
  return cookieJar
}

// Separate warm-up jar for Baidu (different cookie domain than Bing).
let baiduJar = null
let baiduAt = 0

async function baiduCookies() {
  if (baiduJar !== null && Date.now() - baiduAt < COOKIE_TTL_MS) return baiduJar
  try {
    const headers = { ...BROWSER_HEADERS }
    delete headers.Referer
    const res = await fetch('https://www.baidu.com/', {
      headers,
      redirect: 'follow',
      signal: AbortSignal.timeout(10000),
    })
    const set = typeof res.headers.getSetCookie === 'function' ? res.headers.getSetCookie() : []
    const pairs = set.map((c) => c.split(';')[0]).filter((c) => c !== '' && c.includes('='))
    baiduJar = pairs.join('; ')
  } catch {
    baiduJar = baiduJar === null ? '' : baiduJar
  }
  baiduAt = Date.now()
  return baiduJar
}

/**
 * Drop the session jars (v7.0.4 P3-2): after a 429/captcha the surviving old
 * cookie is exactly the one the risk-control path may have flagged — rebuild
 * it instead of hitting the engine with the marked jar again.
 */
function resetCookieJar() {
  cookieJar = null
  cookieAt = 0
}

function resetBaiduJar() {
  baiduJar = null
  baiduAt = 0
}

// --- search registry: search_id -> { query, engine, kind, targets, at } ---
// bing_open(search_id, index) resolves targets from here; `lastEntry` keeps
// the legacy `index`-only path working.
const searchLog = new Map()
let lastEntry = null

function newSearchId() {
  return 'bs' + Date.now().toString(36) + Math.random().toString(36).slice(2, 8)
}

function rememberSearch(entry) {
  const id = newSearchId()
  searchLog.set(id, { ...entry, at: Date.now() })
  lastEntry = { ...entry }
  if (searchLog.size > SEARCH_LOG_CAP) {
    const oldest = searchLog.keys().next().value
    searchLog.delete(oldest)
  }
  return id
}

// --- session circuit breaker (feedback 10.4, v7.0.4 P3-1) ---
// 3+ consecutive filler/empty/captcha responses — or 5+ consecutive
// errors/rate-limits — mark an engine degraded for the rest of the session;
// a one-time channel hint is attached. The two counters are independent and
// reset each other.
const engineStreak = new Map()
const engineErrorStreak = new Map()
const engineDegraded = new Map()
const engineHintSent = new Map()
const engineSuspect = new Map()

function noteSearchOutcome(engine, status) {
  const softFail = status === 'filler' || status === 'empty' || status === 'captcha'
  const hardFail = status === 'error' || status === 'rate_limited'
  if (softFail === false && hardFail === false) {
    engineStreak.set(engine, 0)
    engineErrorStreak.set(engine, 0)
    engineDegraded.set(engine, false)
    return { session_degraded: false, hint: '' }
  }
  if (softFail === true) {
    engineStreak.set(engine, (engineStreak.get(engine) || 0) + 1)
    engineErrorStreak.set(engine, 0)
  } else {
    engineErrorStreak.set(engine, (engineErrorStreak.get(engine) || 0) + 1)
    engineStreak.set(engine, 0)
  }
  const degraded =
    engineDegraded.get(engine) === true ||
    (engineStreak.get(engine) || 0) >= FILLER_STREAK_LIMIT ||
    (engineErrorStreak.get(engine) || 0) >= ERROR_STREAK_LIMIT
  engineDegraded.set(engine, degraded)
  let hint = ''
  if (degraded === true && engineHintSent.get(engine) !== true) {
    engineHintSent.set(engine, true)
    hint =
      engine === 'baidu'
        ? 'Baidu has failed repeatedly this session; switch channel (bing_search / github_search / http_request / web_search).'
        : engine === 'ddg'
          ? 'DuckDuckGo has failed repeatedly this session (endpoint unreachable or blocked); switch channel (bing_search / csdn_search / github_search / http_request / web_search).'
          : engine === 'csdn'
            ? 'CSDN has failed repeatedly this session (WAF risk control or network); switch channel (bing_search / csdn_search / ddg_search / http_request / web_search).'
            : engine === 'github' || engine === 'grep'
              ? 'GitHub / grep.app has failed repeatedly this session (rate limit or network); switch channel (bing_search / code_search / http_request / web_search).'
              : 'This session\'s Bing scraping appears degraded (repeated filler/empty or error responses). Switch strategy: github_search for code/repo queries, code_search for line-level code, ddg_search as the independent web fallback, http_request for site JSON APIs, csdn_search for CSDN content, or web_search.'
  }
  return { session_degraded: degraded, hint }
}

// --- short-TTL query cache (feedback P2-4) ---
const queryCache = new Map()

function cacheGet(key) {
  const hit = queryCache.get(key)
  if (hit === undefined) return null
  if (Date.now() - hit.at > CACHE_TTL_MS) {
    queryCache.delete(key)
    return null
  }
  return hit.out
}

function cachePut(key, out) {
  queryCache.set(key, { at: Date.now(), out })
  if (queryCache.size > 40) {
    const oldest = queryCache.keys().next().value
    queryCache.delete(oldest)
  }
}

const NAMED_ENTITIES = {
  amp: '&', quot: '"', apos: "'", lt: '<', gt: '>',
  nbsp: ' ', ensp: ' ', emsp: ' ', thinsp: ' ',
  middot: '\u00b7', mdash: '\u2014', ndash: '\u2013', hellip: '\u2026',
  rsquo: '\u2019', lsquo: '\u2018', rdquo: '\u201d', ldquo: '\u201c',
  laquo: '\u00ab', raquo: '\u00bb', deg: '\u00b0', copy: '\u00a9',
  reg: '\u00ae', euro: '\u20ac', pound: '\u00a3', yen: '\u00a5',
  trade: '\u2122', plusmn: '\u00b1', times: '\u00d7', bull: '\u2022',
}

function decodeEntities(s) {
  return String(s)
    .replace(/&#(\d+);/g, (_, n) => {
      try { return String.fromCodePoint(Number(n)) } catch { return '' }
    })
    .replace(/&#x([0-9a-fA-F]+);/g, (_, n) => {
      try { return String.fromCodePoint(parseInt(n, 16)) } catch { return '' }
    })
    .replace(/&([a-zA-Z]+);/g, (m, name) => (Object.hasOwn(NAMED_ENTITIES, name) ? NAMED_ENTITIES[name] : m))
}

function stripTags(s) {
  return String(s)
    .replace(/<!--[\s\S]*?-->|<!--[\s\S]*$/gi, ' ')
    .replace(/<script[\s\S]*?<\/script>/gi, ' ')
    .replace(/<style[\s\S]*?<\/style>/gi, ' ')
    .replace(/<[^>]+>/g, ' ')
    .replace(/\s+/g, ' ')
    .replace(/\s+([.,!?;:，。！？；：、])/g, '$1')
    .trim()
}

/**
 * Unescape `\uXXXX` sequences — but ONLY for CJK-range codepoints (>= 0x2E80).
 * Baidu SERP pages embed Chinese text as raw `\u767e\u5ea6` inside inline JSON,
 * which leaked into extracted text (feedback P1-3). Limiting the unescape to
 * the CJK range keeps literal `\uXXXX` sequences in code tutorials intact.
 */
function unescapeUnicode(s) {
  return String(s).replace(/\\u([0-9a-fA-F]{4})/g, (all, h) => {
    const cp = parseInt(h, 16)
    return cp >= 0x2e80 ? String.fromCharCode(cp) : all
  })
}

/** Turn a Bing result href into the destination URL (decodes /ck/a redirects). */
function resolveBingUrl(raw) {
  const u = decodeEntities(String(raw || '').trim())
  if (u === '') return ''
  try {
    const parsed = new URL(u)
    if (parsed.hostname.endsWith('bing.com') && parsed.pathname === '/ck/a') {
      const p = parsed.searchParams.get('u')
      if (p !== null && p.startsWith('a1')) {
        const b64 = p.slice(2).replace(/-/g, '+').replace(/_/g, '/')
        const padded = b64 + '='.repeat((4 - (b64.length % 4)) % 4)
        const decoded = Buffer.from(padded, 'base64').toString('utf8')
        if (decoded.startsWith('http')) return decoded
      }
    }
  } catch {}
  return u
}

const DATE_PREFIX = /^(今天|昨天|前天|\d+\s*天之前|\d+\s*天前|\d+\s*小时前|\d+\s*分钟前|\d{4}年\d{1,2}月\d{1,2}日)/

/** Split a Bing snippet into its leading date (when present) and the text. */
function cleanSnippet(raw) {
  const text = decodeEntities(stripTags(raw))
  const m = text.match(DATE_PREFIX)
  const date = m === null ? '' : m[1].replace(/\s+/g, '')
  let snippet = m === null ? text : text.slice(m[0].length)
  snippet = snippet.replace(/^[\s\u00b7\u2022|]+/, '').trim()
  return { date, snippet }
}

/** Parse organic results out of the Bing HTML search page. */
function parseBingHtml(html) {
  const out = []
  const blocks = html.split(/<li class="b_algo"/i).slice(1)
  for (const block of blocks) {
    const h2 = block.match(/<h2[\s\S]*?<\/h2>/i)
    if (h2 === null) continue
    const a = h2[0].match(/<a[^>]*href="([^"]*)"[^>]*>([\s\S]*?)<\/a>/i)
    if (a === null) continue
    const url = resolveBingUrl(a[1])
    const title = decodeEntities(stripTags(a[2]))
    const afterH2 = block.slice(block.indexOf('</h2>') + 5)
    const p = afterH2.match(/<p[^>]*>([\s\S]*?)<\/p>/i)
    const { date, snippet } = cleanSnippet(p === null ? '' : p[1])
    if (url !== '' && title !== '') out.push({ title, url, snippet, date })
  }
  return out
}

/**
 * Parse Bing's "related searches" (b_rs blocks) — feedback P2-1: the single
 * highest-value correction signal for Chinese long-tail queries.
 */
function parseBingRelated(html) {
  const out = []
  const re = /<li class="b_rs"[^>]*>\s*<a[^>]*>([\s\S]*?)<\/a>/gi
  let m
  while ((m = re.exec(html)) !== null) {
    const t = decodeEntities(stripTags(m[1]))
    if (t !== '' && out.includes(t) === false) out.push(t)
    if (out.length >= 8) break
  }
  return out
}

/** Parse Bing's RSS search output (fallback + news channel). */
function parseBingRss(xml) {
  const out = []
  const items = xml.split(/<item[^>]*>/i).slice(1)
  for (const item of items) {
    const body = item.split(/<\/item>/i)[0]
    const title = body.match(/<title[^>]*>([\s\S]*?)<\/title>/i)
    const link = body.match(/<link[^>]*>([\s\S]*?)<\/link>/i)
    const desc = body.match(/<description[^>]*>([\s\S]*?)<\/description>/i)
    const pub = body.match(/<pubDate[^>]*>([\s\S]*?)<\/pubDate>/i)
    const url = resolveBingUrl(link === null ? '' : link[1])
    if (url === '') continue
    out.push({
      title: decodeEntities(stripTags(title === null ? '' : title[1])) || url,
      url,
      snippet: decodeEntities(stripTags(desc === null ? '' : desc[1])),
      date: pub === null ? '' : decodeEntities(stripTags(pub[1])).replace(/\s+/g, ' ').trim(),
    })
  }
  return out
}

function clampInt(value, min, max, fallback) {
  const n = Math.trunc(Number(value))
  if (!Number.isFinite(n)) return fallback
  return Math.min(max, Math.max(min, n))
}

/** Query tokens for the degradation check: CJK bigrams or ASCII words >= 3. */
function queryTokens(q) {
  const out = new Set()
  const s = String(q).toLowerCase()
  // Latin/numeric words as whole tokens (>= 3 chars), in every query shape.
  for (const w of s.split(/[^a-z0-9]+/)) {
    if (w.length >= 3) out.add(w)
  }
  // CJK has no word boundaries: bigrams inside each contiguous CJK run.
  // Scanning the whole string instead would shard Latin words into grams
  // ("open" -> op/pe/en), letting a first-word hijack SERP pass the gate.
  for (const run of s.match(/[\u4e00-\u9fff]+/g) ?? []) {
    if (run.length === 1) {
      out.add(run)
      continue
    }
    for (let i = 0; i < run.length - 1; i++) out.add(run.slice(i, i + 2))
  }
  return [...out]
}

/**
 * Extract containment tokens from a query (feedback 9.1 / 9.2 / 10.2):
 *  - quoted phrases (ASCII "..." and CJK "..." / 「...」) must appear verbatim
 *    in results, otherwise the SERP is filler;
 *  - dot-joined ASCII identifiers (busex2.BusInfo, aisle.amap.com) are treated
 *    as must-contain even unquoted — search engines split them apart, quotes
 *    or not, so the tool-side check is the only reliable gate.
 */
function parseQuotedTokens(query) {
  const s = String(query)
  const quoted = []
  const reQ = /"([^"]{2,64})"|[“”]([^“”]{2,64})[“”]|「([^「」]{2,64})」/g
  let m
  while ((m = reQ.exec(s)) !== null) {
    const t = (m[1] || m[2] || m[3] || '').trim()
    if (t !== '') quoted.push(t.toLowerCase())
  }
  const stripped = s.replace(reQ, ' ')
  const identifiers = []
  const reId = /\b[A-Za-z][A-Za-z0-9_-]*(?:\.[A-Za-z0-9_-]+)+\b/g
  while ((m = reId.exec(stripped)) !== null) {
    const t = m[0].toLowerCase()
    // Drop version-like strings (DeepSeek-V3.2, GPT-4.5): a purely numeric
    // segment after a dot marks a version, not an identifier. No engine
    // returns the literal, so the containment gate would misfire as filler
    // on every versioned product query.
    if (
      t.length >= 4 &&
      identifiers.includes(t) === false &&
      t.split('.').slice(1).every((seg) => /[a-zA-Z]/.test(seg)) === true
    ) {
      identifiers.push(t)
    }
  }
  return { quoted, identifiers }
}

/** Pull `site:` / `domain:` operators out of a query (feedback 10.1). */
function extractSiteOperator(query) {
  let host = ''
  const q = String(query).replace(/(?:^|\s)(?:site|domain):([^\s"]+)/gi, (_, h) => {
    if (host === '') {
      host = h.toLowerCase().replace(/^https?:\/\//, '').replace(/\/.*$/, '')
    }
    return ' '
  })
  return { host, query: q.replace(/\s+/g, ' ').trim() }
}

function hostOf(url) {
  try {
    return new URL(url).hostname.toLowerCase()
  } catch {
    return ''
  }
}

function sameSite(host, siteHost) {
  if (host === '' || siteHost === '') return false
  return host === siteHost || host.endsWith('.' + siteHost) || siteHost.endsWith('.' + host)
}

/** Per-result token-overlap score in [0, 1] (feedback 10.6). */
function resultOverlap(r, tokens) {
  if (tokens.length === 0) return 0
  const hay = String((r.title || '') + ' ' + (r.url || '') + ' ' + (r.snippet || '') + ' ' + (r.alt || '')).toLowerCase()
  let hit = 0
  for (const t of tokens) {
    if (hay.includes(t)) hit++
  }
  return Math.round((hit / tokens.length) * 100) / 100
}

/**
 * Filler decision, two gates (either firing marks the whole SERP as filler):
 *  1. token-overlap gate (v3 semantics): no result shares ANY query token;
 *  2. containment gate (v7): some quoted phrase / code identifier appears in
 *     NO result at all — the engine silently dropped the must-have term.
 */
function isFiller(query, results, mustTokens) {
  if (results.length === 0) return false
  const hayOf = (r) => String((r.title || '') + ' ' + (r.url || '') + ' ' + (r.snippet || '') + ' ' + (r.alt || '')).toLowerCase()
  const tokens = queryTokens(query)
  if (tokens.length > 0 && results.some((r) => tokens.some((t) => hayOf(r).includes(t))) === false) return true
  const musts = Array.isArray(mustTokens) ? mustTokens : []
  if (musts.length > 0 && musts.some((t) => results.every((r) => hayOf(r).includes(t) === false))) return true
  return false
}

/** Back-compat alias: the v3 token-overlap gate only. */
function isDegraded(query, results) {
  return isFiller(query, results, [])
}

/**
 * Best-hit analysis for the overlap gate (v7.0.4 P1-1): how many DISTINCT
 * query tokens the best result hits. Real results almost always contain >= 2
 * query words; SEO-hijack pages ("John Smith Legacy ..." -> 百度百科 'john')
 * usually collide with exactly ONE high-weight word.
 */
function overlapGate(query, results) {
  const tokens = queryTokens(query)
  const hayOf = (r) => String((r.title || '') + ' ' + (r.url || '') + ' ' + (r.snippet || '') + ' ' + (r.alt || '')).toLowerCase()
  let best = 0
  for (const r of results) {
    let hit = 0
    for (const t of tokens) {
      if (hayOf(r).includes(t) === true) hit++
    }
    if (hit > best) best = hit
  }
  return { tokens: tokens.length, best }
}

/**
 * Two-tier filler classification (v7.0.4 P1-1):
 *  - containment miss (quoted/identifier) or ZERO token overlap => filler;
 *  - best result hitting only ONE of >= 2 query tokens => `suspected`
 *    (status stays ok; finalizeSearch escalates to filler on a second
 *    consecutive suspect — "连续出现再升级");
 *  - single-token queries keep the legacy rule (min(2, tokens.length)).
 */
function assessResults(textQuery, results, mustTokens) {
  const gate = overlapGate(textQuery, results)
  if (results.length === 0) return { filler: false, suspected: false, best: 0, tokens: gate.tokens }
  if (isFiller(textQuery, results, mustTokens) === true) {
    return { filler: true, suspected: false, best: gate.best, tokens: gate.tokens }
  }
  if (gate.tokens >= 2 && gate.best === 1) {
    return { filler: false, suspected: true, best: 1, tokens: gate.tokens }
  }
  return { filler: false, suspected: false, best: gate.best, tokens: gate.tokens }
}

/**
 * Script-mismatch heuristic (v7.0.4 P2-2): a latin query answered with >70%
 * CJK titles, or a CJK query answered with >70% latin titles. Reported as a
 * `locale_mismatch` flag WITHOUT changing status — Chinese users querying
 * English content are normal; the agent decides whether to retry with a
 * different mkt.
 */
function localeMismatch(query, results) {
  const q = String(query)
  const hasCjk = /[\u4e00-\u9fff]/.test(q) === true
  const hasLatin = /[a-z]/i.test(q) === true
  if (results.length < 3 || hasCjk === hasLatin) return false
  const cjkCount = results.filter((r) => /[\u4e00-\u9fff]/.test(String(r.title || '')) === true).length
  const ratio = cjkCount / results.length
  if (hasLatin === true && hasCjk === false) return ratio > 0.7
  return 1 - ratio > 0.7
}

/**
 * Parse Bing image results: thumbnails carry an `m` attribute with JSON
 * (murl = full image URL, purl = source page, t = alt text).
 */
function parseBingImages(html) {
  const out = []
  const re = /<a[^>]*\bm="([^"]*)"[^>]*>/gi
  let m
  while ((m = re.exec(html)) !== null) {
    let meta
    try { meta = JSON.parse(decodeEntities(m[1])) } catch { continue }
    const image = typeof meta.murl === 'string' ? meta.murl : ''
    if (image === '' || /^https?:\/\//.test(image) === false) continue
    const page = typeof meta.purl === 'string' && meta.purl !== '' ? meta.purl : image
    const alt = typeof meta.t === 'string' ? decodeEntities(stripTags(meta.t)) : ''
    out.push({
      title: alt === '' ? (hostOf(image) || image) : alt,
      url: page,
      snippet: '',
      date: '',
      image_url: image,
      alt,
      source_page: page,
    })
  }
  return out
}

/**
 * Strip embedded JSON fragments from SERP snippets (feedback P1-3): Baidu
 * bakes mini-JSON (`"}],"clamp":3}],"isSingleLine":false,...`) into result
 * snippets. Remove ASCII-keyed key/value pairs, then orphan bracket/quote
 * runs. CJK keys never match the ASCII key pattern, so Chinese text survives.
 */
function stripJsonFragments(s) {
  let out = String(s)
  for (let i = 0; i < 3; i++) {
    out = out.replace(/"[a-zA-Z_]\w*"\s*:\s*("(?:[^"\\]|\\.)*"|\{[^{}]*\}|\[[^\[\]]*\]|[\w.$-]+)/g, ' ')
  }
  out = out.replace(/[\{\}\[\]`"]+/g, ' ')
  return out.replace(/,\s*(?=[,\s]|$)/g, ' ').replace(/\s+/g, ' ').trim()
}

/** Snippet for a SERP result chunk: dedicated class first, generic text else. */
function snippetFromChunk(chunk, title) {
  // Match on the RAW chunk so lazy capture stops at the real closing tag —
  // entity-stored `&lt;/div&gt;` must not terminate the capture early.
  const p = String(chunk).match(
    /class="(?:c-abstract|content-right|res-desc|str-text-info|text-layout|space-txt|fz-mid)[^"]*"[^>]*>([\s\S]*?)<\/(?:div|p|span)>/i,
  )
  const clean = (raw) => unescapeUnicode(stripJsonFragments(stripTags(decodeEntities(stripTags(raw)))))
  if (p !== null) {
    // Dedicated snippets are used verbatim — title dedup must NOT apply here
    // (Baidu snippets often START with the title text).
    const s = clean(p[1]).replace(/\s+/g, ' ').trim().slice(0, 200)
    if (s !== '') return s
  }
  // Generic fallback dumps the whole chunk, so the duplicated title (and the
  // leading markup) is removed before returning.
  let text = clean(String(chunk))
  if (title !== '') text = text.split(title).join(' ')
  return text.replace(/\s+/g, ' ').trim().slice(0, 200)
}

/** Loose relative-date extraction from a SERP chunk (best effort). */
function dateFromChunk(chunk) {
  const m = String(chunk).match(/(\d{4}年\d{1,2}月\d{1,2}日|\d{4}-\d{1,2}-\d{1,2}|\d+\s*个?月前|\d+\s*天前|\d+\s*小时前|\d+\s*分钟前)/)
  return m === null ? '' : m[1].replace(/\s+/g, '')
}

/** One web search on one host: HTML scrape with RSS fallback + related searches. */
async function fetchSearch(host, query, count, mkt, signal, opts) {
  const safeCount = clampInt(count, 1, MAX_COUNT, DEFAULT_COUNT)
  const req = buildSearchRequest(host, query, safeCount, mkt, opts)
  const safeMkt = req.safeMkt
  const timeout = AbortSignal.timeout(SEARCH_TIMEOUT_MS)
  const effective = signal === undefined ? timeout : AbortSignal.any([signal, timeout])
  const cookie = await sessionCookies()
  const headers = { ...req.headers }
  if (cookie !== '') headers.Cookie = cookie

  const res = await fetch(req.url, { headers, redirect: 'follow', signal: effective })
  if (res.status === 429) resetCookieJar()
  if (!res.ok) throw new Error(`Bing returned HTTP ${res.status}`)
  const html = await res.text()

  let results = parseBingHtml(html)
  const related = parseBingRelated(html)

  if (results.length === 0) {
    const rssUrl = `https://${host}/search?q=${encodeURIComponent(query)}&format=rss&count=${safeCount}&mkt=${safeMkt}`
    const rssRes = await fetch(rssUrl, { headers, redirect: 'follow', signal: effective })
    if (rssRes.ok) {
      const xml = await rssRes.text()
      results = parseBingRss(xml)
    }
  }

  const seen = new Set()
  results = results.filter((r) => (seen.has(r.url) ? false : (seen.add(r.url), true)))
  const truncated = results.length > safeCount
  return { results: results.slice(0, safeCount), truncated, related }
}

/** One image search on one host (Bing images thumbnails). */
async function fetchSearchImages(host, query, count, mkt, signal) {
  const safeCount = clampInt(count, 1, MAX_COUNT, DEFAULT_COUNT)
  const safeMkt = /^[a-z]{2}-[A-Z]{2}$/.test(String(mkt)) ? mkt : 'zh-CN'
  const timeout = AbortSignal.timeout(SEARCH_TIMEOUT_MS)
  const effective = signal === undefined ? timeout : AbortSignal.any([signal, timeout])
  const cookie = await sessionCookies()
  const headers = { ...BROWSER_HEADERS, 'Accept-Language': acceptLanguageFor(safeMkt) }
  if (cookie !== '') headers.Cookie = cookie

  const qs = new URLSearchParams({ q: query, first: '1', count: String(safeCount), mkt: safeMkt })
  const res = await fetch(`https://${host}/images/search?${qs}`, { headers, redirect: 'follow', signal: effective })
  if (res.status === 429) resetCookieJar()
  if (!res.ok) throw new Error(`Bing returned HTTP ${res.status}`)
  const html = await res.text()

  let results = parseBingImages(html)
  const seen = new Set()
  results = results.filter((r) => (seen.has(r.image_url) ? false : (seen.add(r.image_url), true)))
  const truncated = results.length > safeCount
  return { results: results.slice(0, safeCount), truncated, related: [] }
}

/**
 * Bing News search via RSS (v8 first batch): `format=RSS` is server-rendered,
 * needs no extra parser, and closes the recency gap the web channel has.
 */
async function fetchNewsSearch(query, count, mkt, signal) {
  const safeCount = clampInt(count, 1, MAX_COUNT, DEFAULT_COUNT)
  const safeMkt = /^[a-z]{2}-[A-Z]{2}$/.test(String(mkt)) ? mkt : 'zh-CN'
  const timeout = AbortSignal.timeout(SEARCH_TIMEOUT_MS)
  const effective = signal === undefined ? timeout : AbortSignal.any([signal, timeout])
  const cookie = await sessionCookies()
  const headers = { ...BROWSER_HEADERS, 'Accept-Language': acceptLanguageFor(safeMkt) }
  if (cookie !== '') headers.Cookie = cookie

  const qs = new URLSearchParams({ q: query, format: 'RSS', count: String(safeCount), mkt: safeMkt })
  const res = await fetch(`https://www.bing.com/news/search?${qs.toString()}`, { headers, redirect: 'follow', signal: effective })
  if (res.status === 429) resetCookieJar()
  if (!res.ok) throw new Error(`Bing returned HTTP ${res.status}`)
  const xml = await res.text()
  if (/<item[\s>]/i.test(xml) === false) {
    // The news vertical is geo-redirected to the cn homepage on some
    // deployments (the redirect strips /news/search AND format=RSS). Report
    // that honestly instead of returning a silent empty.
    throw new Error('Bing News RSS unavailable — the news vertical was geo-redirected away from this network (status stays structured; use web search or another channel for recency)')
  }

  let results = parseBingRss(xml)
  const seen = new Set()
  results = results.filter((r) => (seen.has(r.url) ? false : (seen.add(r.url), true)))
  const truncated = results.length > safeCount
  return { results: results.slice(0, safeCount), truncated, related: [] }
}

/**
 * Shared finalize for a fresh search: site: filtering (10.1), status
 * classification (P2-3), per-result index/domain/overlap (10.6), search_id
 * registration (P1-2), circuit-breaker bookkeeping (10.4), cache store (P2-4).
 */
function finalizeSearch(engine, kind, originalQuery, textQuery, siteHost, mustTokens, safeCount, out, cacheKey) {
  let results = out.results
  let site_note = ''
  if (siteHost !== '' && results.length > 0) {
    const filtered = results.filter((r) => sameSite(hostOf(r.url), siteHost) === true)
    if (filtered.length === 0) {
      site_note = `site:${siteHost} 过滤后 0 条命中（引擎返回 ${results.length} 条，均不在该站点内；site: 可能未被引擎执行）`
      results = []
    } else if (filtered.length < results.length) {
      site_note = `site:${siteHost} 过滤：${results.length} -> ${filtered.length} 条`
      results = filtered
    }
  }

  const tokens = queryTokens(textQuery)
  const assess = assessResults(textQuery, results, mustTokens)
  let filler = site_note === '' && assess.filler === true
  let suspected = site_note === '' && assess.suspected === true
  if (suspected === true) {
    // Two-tier escalation (v7.0.4 P1-1): one suspected SERP is a flag, a
    // SECOND consecutive one on the same engine hardens into filler.
    if (engineSuspect.get(engine) === true) {
      filler = true
      suspected = false
      engineSuspect.set(engine, false)
    } else {
      engineSuspect.set(engine, true)
    }
  } else {
    engineSuspect.set(engine, false)
  }
  const status = filler === true ? 'filler' : results.length === 0 ? 'empty' : 'ok'
  const marked = results.map((r, i) => ({
    title: r.title,
    url: r.url,
    snippet: r.snippet,
    date: r.date,
    image_url: r.image_url === undefined ? '' : r.image_url,
    alt: r.alt === undefined ? '' : r.alt,
    source_page: r.source_page === undefined ? '' : r.source_page,
    index: i + 1,
    domain: hostOf(r.url),
    overlap: resultOverlap(r, tokens),
  }))

  const id = rememberSearch({
    query: originalQuery,
    engine,
    kind,
    targets: marked.map((r) => (kind === 'image' ? (r.source_page !== '' ? r.source_page : r.image_url || r.url) : r.url)),
  })
  const breaker = noteSearchOutcome(engine, status)

  const payload = {
    query: originalQuery,
    engine,
    type: kind,
    search_id: id,
    status,
    degraded: status === 'filler',
    filler_detected: status === 'filler',
    suspected: suspected === true,
    locale_mismatch: localeMismatch(originalQuery, marked),
    retryable: status === 'filler' || status === 'rate_limited',
    session_degraded: breaker.session_degraded,
    cached: false,
    count: marked.length,
    truncated: out.truncated === true,
    results: marked,
  }
  if (site_note !== '') payload.site_note = site_note
  if (breaker.hint !== '') payload.session_hint = breaker.hint
  if (Array.isArray(out.related) === true && out.related.length > 0) payload.related_searches = out.related
  cachePut(cacheKey, payload)
  return payload
}

/** Structured failure for a search that never got a usable response. */
function finalizeError(engine, kind, originalQuery, status, error) {
  const message = error instanceof Error ? error.message : String(error)
  const breaker = noteSearchOutcome(engine, status === 'rate_limited' ? 'empty' : status)
  return {
    query: originalQuery,
    engine,
    type: kind,
    search_id: '',
    status,
    degraded: false,
    filler_detected: false,
    retryable: status === 'rate_limited',
    session_degraded: breaker.session_degraded,
    cached: false,
    count: 0,
    truncated: false,
    results: [],
    error: message,
  }
}

/** Web search pipeline: cache -> fetch -> filler retry -> finalize. */
async function runBingSearch(query, count, mkt, signal) {
  const safeCount = clampInt(count, 1, MAX_COUNT, DEFAULT_COUNT)
  const safeMkt = /^[a-z]{2}-[A-Z]{2}$/.test(String(mkt)) ? mkt : 'zh-CN'
  const { host: siteHost, query: siteQuery } = extractSiteOperator(query)
  const { quoted, identifiers } = parseQuotedTokens(siteQuery)
  const mustTokens = [...quoted, ...identifiers]

  const cacheKey = JSON.stringify({ f: 'bing-web', q: query, c: safeCount, m: safeMkt })
  const cached = cacheGet(cacheKey)
  if (cached !== null) return { ...cached, cached: true }

  // The engine keeps the FULL original query (site: included — Bing honours
  // it when the session is healthy); analysis uses the stripped query.
  let out
  try {
    out = await fetchSearch('cn.bing.com', query, safeCount, safeMkt, signal)
  } catch (error) {
    const message = String(error && error.message ? error.message : error)
    return finalizeError('bing', 'web', query, message.includes('HTTP 429') ? 'rate_limited' : 'error', error)
  }
  if (isFiller(siteQuery, out.results, mustTokens) === true && out.results.length > 0) {
    // Filler SERP: retry with a DIFFERENT context, not just a different host
    // (v7.0.4 P2-1) — alternate host + rebuilt cookie jar + ensearch forced
    // on. The three axes are independent; together they cover both the
    // language-hijack and the flagged-cookie failure modes.
    resetCookieJar()
    try {
      const alt = await fetchSearch('www.bing.com', query, safeCount, safeMkt, signal, { ensearch: true })
      if (alt.results.length > 0 && isFiller(siteQuery, alt.results, mustTokens) === false) out = alt
    } catch {}
  }
  return finalizeSearch('bing', 'web', query, siteQuery, siteHost, mustTokens, safeCount, out, cacheKey)
}

/** Image search pipeline (best effort; same status machinery). */
async function runBingSearchImages(query, count, mkt, signal) {
  const safeCount = clampInt(count, 1, MAX_COUNT, DEFAULT_COUNT)
  const safeMkt = /^[a-z]{2}-[A-Z]{2}$/.test(String(mkt)) ? mkt : 'zh-CN'
  const { quoted, identifiers } = parseQuotedTokens(query)
  const mustTokens = [...quoted, ...identifiers]

  const cacheKey = JSON.stringify({ f: 'bing-img', q: query, c: safeCount, m: safeMkt })
  const cached = cacheGet(cacheKey)
  if (cached !== null) return { ...cached, cached: true }

  let out
  try {
    out = await fetchSearchImages('cn.bing.com', query, safeCount, safeMkt, signal)
  } catch (error) {
    const message = String(error && error.message ? error.message : error)
    return finalizeError('bing', 'image', query, message.includes('HTTP 429') ? 'rate_limited' : 'error', error)
  }
  return finalizeSearch('bing', 'image', query, query, '', mustTokens, safeCount, out, cacheKey)
}

/** News search pipeline (v8 first batch): RSS, same status machinery. */
async function runBingSearchNews(query, count, mkt, signal) {
  const safeCount = clampInt(count, 1, MAX_COUNT, DEFAULT_COUNT)
  const safeMkt = /^[a-z]{2}-[A-Z]{2}$/.test(String(mkt)) ? mkt : 'zh-CN'
  const { quoted, identifiers } = parseQuotedTokens(query)
  const mustTokens = [...quoted, ...identifiers]

  const cacheKey = JSON.stringify({ f: 'bing-news', q: query, c: safeCount, m: safeMkt })
  const cached = cacheGet(cacheKey)
  if (cached !== null) return { ...cached, cached: true }

  let out
  try {
    out = await fetchNewsSearch(query, safeCount, safeMkt, signal)
  } catch (error) {
    const message = String(error && error.message ? error.message : error)
    return finalizeError('bing', 'news', query, message.includes('HTTP 429') ? 'rate_limited' : 'error', error)
  }
  return finalizeSearch('bing', 'news', query, query, '', mustTokens, safeCount, out, cacheKey)
}

// --- page reader ---

/** Read up to maxBytes of the response body, decoding UTF-8 incrementally. */
async function readCapped(res, maxBytes) {
  if (typeof res.body?.getReader !== 'function') return await res.text()
  const reader = res.body.getReader()
  const decoder = new TextDecoder()
  let out = ''
  let got = 0
  for (;;) {
    const { done, value } = await reader.read()
    if (done) break
    out += decoder.decode(value, { stream: true })
    got += value.byteLength
    if (got >= maxBytes) {
      try { await reader.cancel() } catch {}
      break
    }
  }
  return out + decoder.decode()
}

const BLOCK_TAGS = /<\/(p|div|li|ul|ol|h[1-6]|tr|table|section|article|blockquote|pre|br)>/gi
const NOISE_TAGS = /<(script|style|noscript|template|svg|iframe|nav|footer|header|aside|form|button)[\s\S]*?<\/\1>/gi

/** Convert fetched HTML to readable text (head removed, block boundaries kept). */
function htmlToText(html) {
  const headless = String(html).replace(/<head[\s\S]*?<\/head>/gi, ' ')
  const noNoise = headless.replace(NOISE_TAGS, ' ')
  const withBreaks = noNoise.replace(BLOCK_TAGS, '\n')
  return unescapeUnicode(stripTags(decodeEntities(stripTags(withBreaks))))
    .replace(/[ \t]+\n/g, '\n')
    .replace(/\n{3,}/g, '\n\n')
    .trim()
}

function pageTitle(html) {
  const t = html.match(/<title[^>]*>([\s\S]*?)<\/title>/i)
  if (t !== null) {
    const s = decodeEntities(stripTags(t[1]))
    if (s !== '') return s
  }
  const og = html.match(/<meta[^>]*property=["']og:title["'][^>]*content=["']([^"']*)["']/i)
  if (og !== null) return decodeEntities(stripTags(og[1]))
  const h1 = html.match(/<h1[^>]*>([\s\S]*?)<\/h1>/i)
  return h1 === null ? '' : decodeEntities(stripTags(h1[1]))
}

/** og:description or meta[name=description] — fallback content for thin pages. */
function pageDescription(html) {
  const og = html.match(/<meta[^>]*property=["']og:description["'][^>]*content=["']([^"']*)["']/i)
  if (og !== null) {
    const s = decodeEntities(stripTags(og[1]))
    if (s !== '') return s
  }
  const meta = html.match(/<meta[^>]*name=["']description["'][^>]*content=["']([^"']*)["']/i)
  return meta === null ? '' : decodeEntities(stripTags(meta[1]))
}

/** Surface a friendlier error for open failures. */
function friendlyError(error, status) {
  if (status === 401 || status === 403 || status === 429) {
    return `HTTP ${status} — the site blocks automated access (common for Baidu Baike and some portals); try another result number or open the site directly in a browser`
  }
  if (status !== undefined && status !== 0) return `HTTP ${status}`
  const cause = error && typeof error === 'object' && error.cause !== undefined ? error.cause : undefined
  if (cause && typeof cause.code === 'string') {
    return `${cause.code}: ${error.message}${isTlsError(error) ? ' — retry with allowInsecureTls: true if the site uses a broken/expired certificate' : ''}`
  }
  return error instanceof Error ? error.message : String(error)
}

const TLS_ERROR_CODES = new Set([
  'ERR_TLS_CERT_ALTNAME_INVALID', 'DEPTH_ZERO_SELF_SIGNED_CERT', 'SELF_SIGNED_CERT_IN_CHAIN',
  'UNABLE_TO_VERIFY_LEAF_SIGNATURE', 'CERT_HAS_EXPIRED', 'CERT_NOT_YET_VALID',
  'UNABLE_TO_GET_ISSUER_CERT', 'UNABLE_TO_GET_ISSUER_CERT_LOCALLY', 'ERR_SSL_TLSV1_ALERT_UNKNOWN_CA',
])

/** Whether a fetch failure is a TLS/certificate problem. */
function isTlsError(error) {
  const cause = error && typeof error === 'object' && error.cause !== undefined ? error.cause : undefined
  if (cause && typeof cause.code === 'string' && TLS_ERROR_CODES.has(cause.code)) return true
  const msg = error instanceof Error ? error.message : String(error)
  return /certificate|TLS|SELF_SIGNED/i.test(msg)
}

/**
 * Fetch a URL with TLS certificate verification DISABLED (allowInsecureTls).
 * Manual redirect loop, capped body, zlib decompression, abort-aware. Returns
 * a minimal Response-like object usable by the rest of the open pipeline.
 */
function insecureFetch(url, headers, signal, redirectsLeft = MAX_REDIRECTS) {
  return new Promise((resolve, reject) => {
    let settled = false
    const onAbort = () => {
      if (!settled) {
        settled = true
        reject(new Error('aborted'))
      }
      req.destroy()
    }
    if (signal !== undefined) signal.addEventListener('abort', onAbort, { once: true })
    const req = httpsMod.get(url, { headers, rejectUnauthorized: false }, (res) => {
      if ([301, 302, 303, 307, 308].includes(res.statusCode) && res.headers.location !== undefined && redirectsLeft > 0) {
        res.resume()
        if (signal !== undefined) signal.removeEventListener('abort', onAbort)
        resolve(insecureFetch(new URL(res.headers.location, url).href, headers, signal, redirectsLeft - 1))
        return
      }
      const chunks = []
      let got = 0
      res.on('data', (c) => {
        got += c.length
        if (got > MAX_FETCH_BYTES) {
          req.destroy(new Error('body too large'))
          return
        }
        chunks.push(c)
      })
      res.on('end', () => {
        if (signal !== undefined) signal.removeEventListener('abort', onAbort)
        if (settled) return
        settled = true
        const buf = Buffer.concat(chunks)
        let body = buf
        const enc = String(res.headers['content-encoding'] || '').toLowerCase()
        try {
          if (enc.includes('gzip')) body = zlibMod.gunzipSync(buf)
          else if (enc.includes('br')) body = zlibMod.brotliDecompressSync(buf)
          else if (enc.includes('deflate')) body = zlibMod.inflateSync(buf)
        } catch {}
        resolve({
          ok: res.statusCode >= 200 && res.statusCode < 300,
          status: res.statusCode,
          url: res.url || url,
          headers: new Headers({ 'content-type': res.headers['content-type'] || 'text/html' }),
          body: new Blob([body]).stream(),
        })
      })
      res.on('error', (e) => {
        if (signal !== undefined) signal.removeEventListener('abort', onAbort)
        if (!settled) {
          settled = true
          reject(e)
        }
      })
    })
    req.on('error', (e) => {
      if (signal !== undefined) signal.removeEventListener('abort', onAbort)
      if (!settled) {
        settled = true
        reject(e)
      }
    })
    req.setTimeout(OPEN_TIMEOUT_MS, () => req.destroy(new Error('timeout')))
  })
}

// --- open-side helpers (feedback 9.4 / 9.5 / 10.1 / 10.3 / P1-3) ---

/**
 * github blob pages are heavy and often time out (feedback 9.5); the raw
 * domain serves the same bytes in plain text. Auto-rewrite, with a note.
 */
function normalizeGithubUrl(rawUrl) {
  let u
  try { u = new URL(String(rawUrl)) } catch { return null }
  if (u.hostname !== 'github.com' && u.hostname.endsWith('.github.com') === false) return null
  const m = u.pathname.match(/^\/([^/]+)\/([^/]+)\/blob\/([^/]+)\/(.+)$/)
  if (m === null) return null
  return {
    url: 'https://raw.githubusercontent.com/' + m[1] + '/' + m[2] + '/' + m[3] + '/' + m[4],
    note: 'github blob -> raw (' + m[1] + '/' + m[2] + '@' + m[3] + ')',
  }
}

const CHECKPOINT_SIGNATURES = [
  ['vercel', /Vercel Security Checkpoint/i],
  ['cloudflare', /Just a moment\.\.\.|Attention Required!|cf-browser-verification|Checking your browser/i],
  ['baidu-captcha', /百度安全验证|wappass\.baidu\.com/i],
  ['baidu-unavailable', /网络不给力/i],
  ['perimeterx', /px-captcha|PerimeterX/i],
]

/** Identify known anti-bot/captcha checkpoint pages by signature (9.4/10.3). */
function isCheckpointPage(html) {
  const s = String(html)
  for (const [name, re] of CHECKPOINT_SIGNATURES) {
    if (re.test(s) === true) return name
  }
  return ''
}

/** Recognize Baidu / Sogou / 360 SERP URLs for the dedicated clean parser. */
function detectSerpEngine(u) {
  const host = u.hostname.toLowerCase()
  if ((host === 'www.baidu.com' || host === 'm.baidu.com') && (u.pathname === '/s' || u.pathname === '/sf')) return 'baidu'
  if (host.endsWith('sogou.com') && (u.pathname === '/web' || u.pathname === '/link')) return 'sogou'
  if ((host === 'www.so.com' || host === 'so.com') && u.pathname === '/s') return '360'
  return ''
}

/** SERP entries from title-anchor regexes (Sogou / 360 layout). */
function serpEntriesFromAnchors(html, re, base) {
  const matches = []
  let m
  while ((m = re.exec(html)) !== null) {
    matches.push({ href: decodeEntities(m[1]).trim(), titleHtml: m[2], at: m.index, after: re.lastIndex })
  }
  const entries = []
  for (let i = 0; i < matches.length; i++) {
    const chunk = html.slice(matches[i].after, i + 1 < matches.length ? matches[i + 1].at : matches[i].after + 3000)
    const title = decodeEntities(stripTags(matches[i].titleHtml))
    if (title === '') continue
    let url = matches[i].href
    if (url !== '' && url.startsWith('/') === true && base !== '') {
      try { url = new URL(url, base).href } catch {}
    }
    if (url === '' || /^https?:\/\//.test(url) === false) continue
    entries.push({ title, url, snippet: snippetFromChunk(chunk, title), date: dateFromChunk(chunk) })
  }
  return entries
}

/**
 * Baidu SERP parser: organic containers carry mu="<real url>", so no redirect
 * resolution is needed. Related searches ("相关搜索/大家还在搜") come from
 * /s?wd= anchors — feedback P2-1 names them the highest-value signal.
 */
function parseBaiduSerp(html) {
  const entries = []
  const starts = []
  const reStart = /<div[^>]*\bmu="([^"]*)"[^>]*>/gi
  let m
  while ((m = reStart.exec(html)) !== null) {
    starts.push({ mu: decodeEntities(m[1]).trim(), at: m.index, after: reStart.lastIndex })
  }
  for (let i = 0; i < starts.length; i++) {
    const chunk = html.slice(starts[i].after, i + 1 < starts.length ? starts[i + 1].at : starts[i].after + 4000)
    const t = chunk.match(/<h3[^>]*>\s*<a[^>]*>([\s\S]*?)<\/a>/i) || chunk.match(/<h3[^>]*>([\s\S]*?)<\/h3>/i)
    const title = t === null ? '' : decodeEntities(stripTags(t[1]))
    if (title === '' || starts[i].mu === '' || /^https?:\/\//.test(starts[i].mu) === false) continue
    entries.push({ title, url: starts[i].mu, snippet: snippetFromChunk(chunk, title), date: dateFromChunk(chunk) })
  }
  const relatedRaw = []
  const reRel = /<a[^>]*href="[^"]*\/s\?wd=([^&"\s]+)[^"]*"[^>]*>([\s\S]*?)<\/a>/gi
  while ((m = reRel.exec(html)) !== null) {
    let text = decodeEntities(stripTags(m[2]))
    if (text === '') {
      try { text = decodeURIComponent(m[1]) } catch { text = '' }
    }
    if (text !== '' && relatedRaw.includes(text) === false && text.length > 1) relatedRaw.push(text)
    if (relatedRaw.length >= 12) break
  }
  // Baidu appends off-topic news recommendations after the real related
  // searches; keep items sharing a token with the SERP title, and fall back
  // to the raw list when the filter would kill nearly everything.
  let related = relatedRaw
  if (relatedRaw.length > 4) {
    const refTokens = queryTokens(pageTitle(html).replace(/_百度[^_]*$/, ''))
    const onTopic = relatedRaw.filter((t) => refTokens.some((tok) => t.toLowerCase().includes(tok)) === true)
    related = onTopic.length >= 2 ? onTopic : relatedRaw
  }
  return { entries, related: related.slice(0, 8) }
}

function parseSogouSerp(html) {
  const entries = serpEntriesFromAnchors(
    html,
    /<h3[^>]*class="[^"]*(?:vr-title|pt)[^"]*"[^>]*>\s*<a[^>]*href="([^"]+)"[^>]*>([\s\S]*?)<\/a>/gi,
    'https://www.sogou.com',
  )
  return { entries, related: [] }
}

function parseSo360Serp(html) {
  const entries = serpEntriesFromAnchors(
    html,
    /<h3[^>]*class="[^"]*res-title[^"]*"[^>]*>\s*<a[^>]*href="([^"]+)"[^>]*>([\s\S]*?)<\/a>/gi,
    'https://www.so.com',
  )
  return { entries, related: [] }
}

function serpFail(url, notes, status, error, extra) {
  return {
    ok: false,
    url,
    title: '',
    statusCode: 0,
    totalChars: 0,
    offset: 0,
    returnedChars: 0,
    truncated: false,
    text: '',
    status,
    engine: '',
    entries: [],
    related_searches: [],
    error,
    ...(notes.length > 0 ? { normalized: [...notes] } : {}),
    ...(extra || {}),
  }
}

/**
 * Clean SERP extraction for bing_open on Baidu / Sogou / 360 result pages
 * (feedback P1-3): structured entries + related searches, captcha pages as
 * structured status, and a raw-text fallback when the parser finds nothing —
 * a SERP page NEVER returns as a "successful" wall of boilerplate again.
 */
async function serpResult(engine, parsedUrl, maxChars, signal, notes) {
  let headers = { ...OPEN_HEADERS }
  if (engine === 'baidu') {
    const cookie = await baiduCookies()
    headers = { ...BROWSER_HEADERS, Referer: 'https://www.baidu.com/' }
    if (cookie !== '') headers.Cookie = cookie
  }
  let res
  try {
    res = await fetch(parsedUrl.href, { headers, redirect: 'follow', signal })
  } catch (error) {
    return serpFail(parsedUrl.href, notes, 'error', friendlyError(error, 0))
  }
  if (res.ok === false) {
    const status = res.status === 429 ? 'rate_limited' : 'error'
    return serpFail(res.url || parsedUrl.href, notes, status, friendlyError(undefined, res.status))
  }
  const html = await readCapped(res, MAX_FETCH_BYTES)
  const finalUrl = res.url || parsedUrl.href
  const title = pageTitle(html)
  const checkpoint = isCheckpointPage(html)
  if (checkpoint !== '') {
    const status = checkpoint.startsWith('baidu') === true ? 'captcha' : 'blocked'
    return serpFail(finalUrl, notes, status, `拦截页（${checkpoint}）——搜索引擎风控，稍后重试或换通道；这不是目标站内容`, { title, statusCode: res.status })
  }
  const parsed = engine === 'baidu' ? parseBaiduSerp(html) : engine === 'sogou' ? parseSogouSerp(html) : parseSo360Serp(html)
  if (parsed.entries.length === 0) {
    const text = htmlToText(html).slice(0, 2000)
    return serpFail(finalUrl, notes, 'empty', `SERP 解析为 0 条（可能被反爬或页面改版）；附提取文本前 ${text.length} 字符供人工判断`, {
      title,
      statusCode: res.status,
      totalChars: text.length,
      returnedChars: text.length,
      text,
    })
  }
  const entries = parsed.entries.slice(0, 30).map((e, i) => ({
    title: e.title,
    url: e.url,
    snippet: e.snippet,
    date: e.date,
    index: i + 1,
    domain: hostOf(e.url),
  }))
  return {
    ok: true,
    url: finalUrl,
    title,
    statusCode: res.status,
    totalChars: 0,
    offset: 0,
    returnedChars: 0,
    truncated: false,
    text: '',
    status: 'ok',
    engine,
    entries,
    related_searches: parsed.related,
    ...(notes.length > 0 ? { normalized: [...notes] } : {}),
  }
}

// --- v8 first batch: DuckDuckGo (independent web channel) ---

/** Decode a DuckDuckGo redirect href (/l/?uddg=<enc>) into the target URL. */
function resolveDdgUrl(raw) {
  const href = decodeEntities(String(raw || '').trim())
  if (href === '') return ''
  try {
    const u = new URL(href, 'https://duckduckgo.com')
    if (u.hostname.endsWith('duckduckgo.com') === true && u.pathname.startsWith('/l') === true) {
      const target = u.searchParams.get('uddg')
      if (target !== null && target !== '') return decodeURIComponent(target)
    }
  } catch {}
  return /^https?:\/\//.test(href) === true ? href : ''
}

/** Parse the server-rendered html.duckduckgo.com SERP. */
function parseDdgSerp(html) {
  const matches = []
  const re = /<a[^>]*class="[^"]*result__a[^"]*"[^>]*href="([^"]*)"[^>]*>([\s\S]*?)<\/a>/gi
  let m
  while ((m = re.exec(html)) !== null) {
    matches.push({ href: m[1], titleHtml: m[2], at: m.index, after: re.lastIndex })
  }
  const entries = []
  for (let i = 0; i < matches.length; i++) {
    const chunk = html.slice(matches[i].after, i + 1 < matches.length ? matches[i + 1].at : matches[i].after + 2500)
    const title = decodeEntities(stripTags(matches[i].titleHtml))
    const url = resolveDdgUrl(matches[i].href)
    if (title === '' || url === '') continue
    const sn = chunk.match(/class="[^"]*result__snippet[^"]*"[^>]*>([\s\S]*?)<\/a>/i)
    const snippet = sn === null ? '' : unescapeUnicode(decodeEntities(stripTags(sn[1]))).replace(/\s+/g, ' ').trim().slice(0, 200)
    entries.push({ title, url, snippet, date: '' })
  }
  return entries
}

/** Parse the ultra-light lite.duckduckgo.com SERP (fallback channel). */
function parseDdgLite(html) {
  const matches = []
  for (const re of [
    /<a[^>]*class='result-link'[^>]*href="([^"]*)"[^>]*>([\s\S]*?)<\/a>/gi,
    /<a[^>]*href="([^"]*)"[^>]*class='result-link'[^>]*>([\s\S]*?)<\/a>/gi,
  ]) {
    let m
    while ((m = re.exec(html)) !== null) {
      matches.push({ href: m[1], titleHtml: m[2], at: m.index, after: re.lastIndex })
    }
  }
  matches.sort((a, b) => a.at - b.at)
  const entries = []
  for (let i = 0; i < matches.length; i++) {
    const chunk = html.slice(matches[i].after, i + 1 < matches.length ? matches[i + 1].at : matches[i].after + 1500)
    const title = decodeEntities(stripTags(matches[i].titleHtml))
    const url = resolveDdgUrl(matches[i].href)
    if (title === '' || url === '') continue
    const sn = chunk.match(/class="result-snippet"[^>]*>([\s\S]*?)<\/td>/i)
    const snippet = sn === null ? '' : unescapeUnicode(decodeEntities(stripTags(sn[1]))).replace(/\s+/g, ' ').trim().slice(0, 200)
    entries.push({ title, url, snippet, date: '' })
  }
  return entries
}

/** One DuckDuckGo search: html endpoint first, lite fallback, dedupe, cap. */
async function fetchDdgSearch(query, count, signal) {
  const safeCount = clampInt(count, 1, MAX_COUNT, DEFAULT_COUNT)
  const timeout = AbortSignal.timeout(SEARCH_TIMEOUT_MS)
  const effective = signal === undefined ? timeout : AbortSignal.any([signal, timeout])
  const headers = { ...OPEN_HEADERS, Referer: 'https://duckduckgo.com/' }
  const res = await fetch('https://html.duckduckgo.com/html/?q=' + encodeURIComponent(query), { headers, redirect: 'follow', signal: effective })
  if (!res.ok) throw new Error(`DuckDuckGo returned HTTP ${res.status}`)
  let entries = parseDdgSerp(await res.text())
  if (entries.length === 0) {
    const res2 = await fetch('https://lite.duckduckgo.com/lite/?q=' + encodeURIComponent(query), { headers, redirect: 'follow', signal: effective })
    if (res2.ok === true) entries = parseDdgLite(await res2.text())
  }
  const seen = new Set()
  entries = entries.filter((e) => (seen.has(e.url) === true ? false : (seen.add(e.url), true)))
  const truncated = entries.length > safeCount
  return { results: entries.slice(0, safeCount), truncated }
}

function projectSource(r) {
  // Defensive: only ever emit present, non-empty string fields. An undefined
  // key value is NOT lossless JSON and would fail the harness snapshot check.
  const out = { url: r.url }
  if (typeof r.title === 'string' && r.title !== '') out.title = r.title
  if (typeof r.snippet === 'string' && r.snippet !== '') out.snippet = r.snippet
  if (typeof r.date === 'string' && r.date !== '') out.publishedAt = r.date
  return out
}

// ── CSDN channel (so.csdn.net /api/v3/search JSON) ──────────────────────
const CSDN_TRACKING_PARAMS = ['ops_request_misc', 'request_id', 'biz_id', 'ty_from', 'searchsvg', 'cdt', 'spm']

/**
 * Strip CSDN search tracking parameters from a result URL, keeping the article
 * or download path intact.
 * @param raw - raw URL from the search API.
 * @returns the cleaned URL, or the input when it does not parse.
 */
function cleanCsdnUrl(raw) {
  try {
    const u = new URL(String(raw))
    for (const key of [...u.searchParams.keys()]) {
      if (CSDN_TRACKING_PARAMS.includes(key) || key.startsWith('utm_')) u.searchParams.delete(key)
    }
    return u.toString()
  } catch { return String(raw) }
}

/**
 * Normalize a /api/v3/search JSON payload into search entries plus related tags.
 * @param payload - the parsed API response object.
 * @returns entries (title/url/snippet/date/author/type/stats), related tag lists,
 *   the server-side total, and any query rewrite the engine applied.
 */
function parseCsdnApi(payload) {
  const items = Array.isArray(payload.result_vos) ? payload.result_vos : []
  const entries = []
  for (const r of items) {
    if (typeof r !== 'object' || r === null) continue
    const title = decodeEntities(stripTags(String(r.title ?? ''))).trim()
    const url = cleanCsdnUrl(String(r.url ?? ''))
    if (title === '' || url === '') continue
    const snippet = decodeEntities(stripTags(String(r.description ?? r.body ?? ''))).trim()
    const date = typeof r.create_time_str === 'string' && r.create_time_str !== ''
      ? r.create_time_str
      : typeof r.update_time === 'string' ? r.update_time : ''
    entries.push({
      title,
      url,
      snippet: snippet.length > 300 ? snippet.slice(0, 300) + '…' : snippet,
      date,
      author: String(r.nickname ?? r.username ?? ''),
      type: String(r.type ?? ''),
      views: Number(r.viewcount ?? r.view ?? 0) || 0,
      diggs: Number(r.diggcount ?? r.digg ?? 0) || 0,
      comments: Number(r.commentcount ?? 0) || 0,
    })
  }
  const related = Array.isArray(payload.tag_lists)
    ? payload.tag_lists.filter((x) => typeof x === 'string' && x !== '').slice(0, 12)
    : []
  const total = Number(payload.total) || 0
  const queryRewrite = typeof payload.query_rewrite === 'string' ? payload.query_rewrite : ''
  return { entries, related, total, queryRewrite }
}

function apply(ctx) {
  ctx.systemPrompt.section({
    name: 'tool:bing_search',
    order: 105,
    text: 'Use the bing_search tool to search the web through Bing directly (no API, browser-style scraping of cn.bing.com with an automatic session). It returns numbered results with titles, URLs, snippets and dates. Set count (1-50, default 10) to control how many results come back — most queries return up to 10 organic results. type:"image" searches Bing Images (returns image_url + source page + alt text). Every response carries a structured status: ok | filler | empty | rate_limited | error — filler/empty mean the results share nothing with the query (anti-bot), so rephrase or switch channels instead of retrying blindly. related_searches (when present) lists Bing query suggestions worth trying. Each call returns a search_id; pass it with index to bing_open to open a result deterministically. session_degraded: true means this session\'s Bing scraping has failed repeatedly — switch to github_search / csdn_search / ddg_search / http_request / web_search. Cite the relevant URLs as markdown links in your answer.',
  })

  ctx.systemPrompt.section({
    name: 'tool:bing_open',
    order: 106,
    text: 'Use the bing_open tool to read the full content of a web page as readable text. Pass url directly (PRIMARY usage), or index from the most recent bing_search, or search_id + index for a specific earlier search. Long pages are paged with offset (character offset into the extracted text). timeout_ms (3000-60000, default 25000) overrides the per-request timeout for slow sites. Every response carries a status: ok | js_required | blocked | captcha | empty | rate_limited | error — js_required means a JS-rendered shell (use another source), blocked/captcha mean an anti-bot page, empty means zero extracted text and is never returned as success. Baidu / Sogou / 360 search-result URLs are parsed into clean structured entries + related searches instead of raw boilerplate. github.com blob URLs are auto-rewritten to raw.githubusercontent.com. allowInsecureTls: true retries one request with certificate verification disabled (broken/expired certificates only). Cite the URL as a markdown link when you use its content.',
  })

  ctx.systemPrompt.section({
    name: 'tool:github_search',
    order: 108,
    text: 'Use the github_search tool to query the GitHub REST API directly (kind: repositories | issues | users). For code identifiers, library names, error messages, or domain-like strings, GitHub repo/issue search hits where general web engines fail. Standard GitHub query syntax applies (e.g. "aisle.amap.com", repo:owner/name, language:python, stars:>100). Unauthenticated search is rate-limited (10 requests/minute); set the GITHUB_TOKEN environment variable to raise limits. Prefer this over bing_search for anything code- or repository-shaped.',
  })

  ctx.systemPrompt.section({
    name: 'tool:http_request',
    order: 109,
    text: 'Use the http_request tool for RAW HTTP access: JSON APIs, raw.githubusercontent.com, manifest files, endpoint probing (method, headers, body, timeout_ms, max_bytes, follow_redirects, allow_insecure_tls). It returns status, headers, content_type and the body text (json flag when parseable) WITHOUT the readable-text pipeline — never pipe JSON APIs through bing_open, which strips and truncates structured data. body_offset / body_max_chars page through large bodies. This is a debugging probe for one-shot requests, not a crawler framework.',
  })

  ctx.systemPrompt.section({
    name: 'tool:archive_lookup',
    order: 110,
    text: 'Use the archive_lookup tool to query the Wayback Machine CDX index for a URL: it returns the capture timeline (timestamp, status code, mimetype) and can fetch the readable text of a chosen snapshot (fetch_snapshot: true, optional timestamp for nearest capture). Use it to answer "when did this page/interface change or break" and to read pages that are gone. archive.org can be slow or unreachable on some networks; keep limit modest.',
  })

  ctx.systemPrompt.section({
    name: 'tool:ddg_search',
    order: 111,
    text: 'Use the ddg_search tool as the INDEPENDENT second web channel: it scrapes DuckDuckGo\'s server-rendered HTML endpoints (no key, no JS) and shares no infrastructure with cn.bing.com — when bing_search reports filler/suspected/locale_mismatch/session_degraded, switch here instead of rephrasing endlessly. Same contract as bing_search: numbered results, structured status, per-result overlap, search_id + index for bing_open.',
  })

  ctx.systemPrompt.section({
    name: 'tool:code_search',
    order: 112,
    text: 'Use the code_search tool for LINE-LEVEL code search across public repositories (grep.app JSON API, no key). It sits below github_search\'s repo/issue granularity: exact identifiers, error strings, decompiled or mirrored code fragments. Results carry repo · path and can be opened via bing_open (raw.githubusercontent targets are prebuilt).',
  })

  ctx.systemPrompt.section({
    name: 'tool:csdn_search',
    order: 113,
    text: 'Use the csdn_search tool for CSDN (Chinese tech community) queries: blog articles, download resources, and CSDN\'s own search ranking via its so.csdn.net JSON API (no key). Returns numbered results with titles, URLs, snippets, dates, authors and view/comment stats, plus related tags. status: ok | filler | empty | captcha | rate_limited | error — CSDN gates some queries behind WAF captcha, so back off and switch channels instead of hammering. Pass search_id + index to bing_open to read an article fully.',
  })

  ctx.tools.register({
    name: 'bing_search',
    description:
      'Search the web with Bing (cn.bing.com) directly, as a browser client would — no API key. Returns NUMBERED results with titles, URLs, snippets and dates; pass a result number to bing_open (index) to read that page fully. type:"image" searches Bing Images; type:"news" searches Bing News (RSS, with dates) for recency-sensitive queries. Every response carries structured status (ok/filler/empty/rate_limited/error), related_searches and a search_id for bing_open. suspected:true marks a word-hijack suspicion (best result shares only ONE query token — verify domains or rephrase; a second consecutive suspect hardens to filler); locale_mismatch:true marks query/result language disagreement — retry with another mkt before switching channels. (v8)',
    parameters: {
      type: 'object',
      properties: {
        query: { type: 'string', description: 'The search query.' },
        count: { type: 'number', description: 'How many results to return, 1-50. Default 10.' },
        mkt: { type: 'string', description: 'Market/language code, e.g. zh-CN or en-US. Default zh-CN. setlang/Accept-Language follow mkt; non-Chinese mkt adds ensearch=1.' },
        type: { type: 'string', enum: ['web', 'image', 'news'], description: 'Search type. Default web; image searches Bing Images; news searches Bing News via RSS.' },
      },
      required: ['query'],
    },
    output: {
      schema: {
        type: 'object',
        additionalProperties: false,
        properties: {
          query: { type: 'string' },
          engine: { type: 'string' },
          type: { type: 'string', enum: ['web', 'image', 'news'] },
          search_id: { type: 'string' },
          status: { type: 'string', enum: ['ok', 'filler', 'empty', 'rate_limited', 'error'] },
          degraded: { type: 'boolean' },
          filler_detected: { type: 'boolean' },
          suspected: { type: 'boolean', description: 'word-hijack suspicion: best result shares only ONE query token' },
          locale_mismatch: { type: 'boolean', description: 'query and result languages disagree — consider another mkt' },
          retryable: { type: 'boolean' },
          session_degraded: { type: 'boolean' },
          cached: { type: 'boolean' },
          count: { type: 'number' },
          truncated: { type: 'boolean' },
          site_note: { type: 'string' },
          session_hint: { type: 'string' },
          related_searches: { type: 'array', items: { type: 'string' } },
          error: { type: 'string' },
          results: {
            type: 'array',
            items: {
              type: 'object',
              additionalProperties: false,
              properties: {
                title: { type: 'string' },
                url: { type: 'string' },
                snippet: { type: 'string' },
                date: { type: 'string' },
                image_url: { type: 'string' },
                alt: { type: 'string' },
                source_page: { type: 'string' },
                index: { type: 'number' },
                domain: { type: 'string' },
                overlap: { type: 'number' },
              },
              required: ['title', 'url'],
            },
          },
        },
        required: ['query', 'engine', 'type', 'search_id', 'status', 'degraded', 'filler_detected', 'retryable', 'session_degraded', 'cached', 'count', 'truncated', 'results'],
      },
      render(_args, value) {
        const parts = []
        const head = `Bing (${value.type}): ${value.count} result(s) for "${value.query}" [status=${value.status}${value.cached === true ? ', cached' : ''}${value.search_id !== '' ? `, search_id=${value.search_id}` : ''}]${value.truncated === true ? ' (more available; increase count)' : ''}.`
        parts.push(head)
        if (value.results.length === 0) {
          parts.push(value.status === 'empty' ? 'Bing returned no results for this query.' : 'No results.')
        } else if (value.type === 'image') {
          parts.push(
            value.results
              .map((r) => `${r.index}. img ${r.image_url}${r.alt !== '' ? `  alt="${r.alt}"` : ''}\n   source: ${r.url}`)
              .join('\n'),
          )
        } else {
          parts.push(
            value.results
              .map((r) => {
                const meta = [r.snippet, r.date !== '' ? `(${r.date})` : ''].filter((x) => x !== '' && x !== undefined).join(' ')
                return `${r.index}. [${r.title}](${r.url})${meta === '' ? '' : ` — ${meta}`}`
              })
              .join('\n'),
          )
        }
        if (value.status === 'filler') {
          parts.push('Note: filler detected — the results share nothing with the query (anti-bot filler). Rephrase the query or switch channels.')
          const qinfo = parseQuotedTokens(value.query)
          if (qinfo.quoted.length > 0 || qinfo.identifiers.length > 0) {
            parts.push('The query carries a quoted phrase / code identifier: prefer github_search (repo/issue search) or http_request (site JSON API) over web engines.')
          }
        }
        if (value.suspected === true) {
          parts.push('SUSPECTED word-hijack: the best result shares only ONE query token (a high-weight word likely hijacked the SERP). Verify domains before citing, or rephrase — a second consecutive suspect will be marked filler.')
        }
        if (value.locale_mismatch === true) {
          parts.push('locale_mismatch: the query language and the result language disagree — retry with another mkt (e.g. mkt=en-US) before switching channels.')
        }
        if (value.status === 'rate_limited') parts.push('Bing answered HTTP 429 (rate limited) — wait a moment or switch channels.')
        if (typeof value.site_note === 'string' && value.site_note !== '') parts.push('Site filter: ' + value.site_note)
        if (Array.isArray(value.related_searches) === true && value.related_searches.length > 0) {
          parts.push('Related searches: ' + value.related_searches.join(' | '))
        }
        if (value.session_degraded === true) {
          parts.push('WARNING: ' + (typeof value.session_hint === 'string' && value.session_hint !== '' ? value.session_hint : 'this engine is degraded for this session.'))
        }
        parts.push('To read a result in full, call bing_open with url, or with index (+ search_id for a specific search).')
        return [{ type: 'text', text: parts.join('\n\n') + '\n\nCite the relevant URLs above as markdown links in your answer.' }]
      },
      presentationMeta(_args, value) {
        const sources = value.results.map((r) => {
          const src = { url: value.type === 'image' ? (r.source_page !== '' ? r.source_page : r.image_url || r.url) : r.url }
          const title = value.type === 'image' ? (r.alt !== '' ? r.alt : r.image_url) : r.title
          if (title !== '') src.title = title
          if (value.type !== 'image' && typeof r.snippet === 'string' && r.snippet !== '') src.snippet = r.snippet
          return src
        })
        return { sources, truncated: value.truncated === true }
      },
    },
    timeoutMs: 60000,
    isConcurrencySafe: () => true,
    async execute(args, exec) {
      const a = typeof args === 'object' && args !== null ? args : {}
      const query = typeof a.query === 'string' ? a.query.trim() : ''
      if (query === '') throw new Error('query must be a non-empty string')
      const type = a.type === 'image' ? 'image' : a.type === 'news' ? 'news' : 'web'
      return type === 'image'
        ? await runBingSearchImages(query, a.count, a.mkt, exec.signal)
        : type === 'news'
          ? await runBingSearchNews(query, a.count, a.mkt, exec.signal)
          : await runBingSearch(query, a.count, a.mkt, exec.signal)
    },
    presentCall(args) {
      if (typeof args === 'object' && args !== null && typeof args.query === 'string' && args.query.trim() !== '') {
        return { card: 'generic', title: args.query, kind: 'search', rawInput: args.query }
      }
      return undefined
    },
    presentResult(args, result) {
      if (result.isError) return undefined
      const meta = result.meta
      if (meta === undefined || typeof meta !== 'object' || meta === null || Array.isArray(meta.sources) === false) return undefined
      const title = typeof args === 'object' && args !== null && typeof args.query === 'string' && args.query.trim() !== '' ? args.query : 'Bing search'
      return {
        card: 'web',
        kind: 'search',
        title,
        sources: meta.sources,
        truncated: meta.truncated === true,
      }
    },
  })

  ctx.tools.register({
    name: 'bing_open',
    description:
      'Read the full content of a web page as readable text. Pass url (any HTTP(S) link, e.g. a paper) OR index (1-based number of a result from the most recent bing_search) OR search_id + index (a specific earlier bing_search). Long pages are paged with offset (character offset into the extracted text); repeat with offset to read more. timeout_ms overrides the request timeout for slow sites. Baidu/Sogou/360 SERP URLs return clean structured entries + related searches. Every response carries a status (ok/js_required/blocked/captcha/empty/rate_limited/error). allowInsecureTls: true retries with certificate verification disabled when a site has a broken/expired/mismatched certificate. (v7)',
    parameters: {
      type: 'object',
      properties: {
        url: { type: 'string', description: 'The page URL to open. Optional if index/search_id is given.' },
        index: { type: 'number', description: '1-based result number from the most recent bing_search call, or from search_id\'s search.' },
        search_id: { type: 'string', description: 'search_id from an earlier search (bing_search / csdn_search / ddg_search / github_search / code_search); requires index. Deterministic alternative to the last-search index.' },
        maxChars: { type: 'number', description: 'How many characters of text to return, 100-100000. Default 20000.' },
        offset: { type: 'number', description: 'Character offset into the extracted text to start from. Default 0.' },
        timeout_ms: { type: 'number', description: 'Per-request timeout in ms, 3000-60000. Default 25000.' },
        allowInsecureTls: { type: 'boolean', description: 'Retry with TLS certificate verification disabled when the site has a broken/expired/mismatched certificate. Default false. Use with caution.' },
      },
    },
    output: {
      schema: {
        type: 'object',
        additionalProperties: false,
        properties: {
          ok: { type: 'boolean' },
          url: { type: 'string' },
          title: { type: 'string' },
          statusCode: { type: 'number' },
          totalChars: { type: 'number' },
          offset: { type: 'number' },
          returnedChars: { type: 'number' },
          truncated: { type: 'boolean' },
          text: { type: 'string' },
          status: { type: 'string', enum: ['ok', 'js_required', 'blocked', 'captcha', 'empty', 'rate_limited', 'error'] },
          engine: { type: 'string' },
          entries: {
            type: 'array',
            items: {
              type: 'object',
              additionalProperties: false,
              properties: {
                title: { type: 'string' },
                url: { type: 'string' },
                snippet: { type: 'string' },
                date: { type: 'string' },
                index: { type: 'number' },
                domain: { type: 'string' },
              },
              required: ['title', 'url'],
            },
          },
          related_searches: { type: 'array', items: { type: 'string' } },
          normalized: { type: 'array', items: { type: 'string' } },
          error: { type: 'string' },
        },
        required: ['ok', 'url', 'title', 'statusCode', 'totalChars', 'offset', 'returnedChars', 'truncated', 'text', 'status'],
      },
      render(args, value) {
        if (value.ok !== true) {
          const statusTag = value.status !== '' && value.status !== 'error' ? ` [status=${value.status}]` : ''
          return [{ type: 'text', text: `Failed to open ${value.url}: ${value.error === '' ? 'unknown error' : value.error}${statusTag}` }]
        }
        if (Array.isArray(value.entries) === true && value.entries.length > 0) {
          const lines = value.entries.map((e) => {
            const meta = [e.snippet, e.date !== '' ? `(${e.date})` : ''].filter((x) => x !== '' && x !== undefined).join(' ')
            return `${e.index}. [${e.title}](${e.url})${meta === '' ? '' : ` — ${meta}`}`
          })
          const head = `# ${value.title}\nURL: ${value.url} [engine=${value.engine}, ${value.entries.length} entries]\n\n`
          const rel = Array.isArray(value.related_searches) === true && value.related_searches.length > 0
            ? `\n\n相关搜索/大家还在搜: ${value.related_searches.join(' | ')}`
            : ''
          return [{ type: 'text', text: head + lines.join('\n') + rel }]
        }
        const head = `# ${value.title}\nURL: ${value.url}\n[chars ${value.offset}-${value.offset + value.returnedChars} of ${value.totalChars}]${value.status !== 'ok' ? ` [status=${value.status}]` : ''}\n\n`
        let note = ''
        if (value.status === 'js_required') {
          note = '\n\nWARNING: this page looks like a JS-rendered shell; the text above is mostly boilerplate/meta description. Prefer another source (search for the same content elsewhere, use http_request for its JSON API, or archive_lookup).'
        }
        if (Array.isArray(value.normalized) === true && value.normalized.length > 0) {
          note += `\n\n(normalized: ${value.normalized.join('; ')})`
        }
        const tail = value.truncated === true
          ? `\n\n(more text available — call bing_open again with offset=${value.offset + value.returnedChars} to continue)`
          : ''
        return [{ type: 'text', text: head + value.text + note + tail }]
      },
      presentationMeta(_args, value) {
        return { url: value.url, title: value.title, statusCode: value.statusCode, truncated: value.truncated === true, status: value.status }
      },
    },
    timeoutMs: 75000,
    isConcurrencySafe: () => true,
    async execute(args, exec) {
      const a = typeof args === 'object' && args !== null ? args : {}
      const rawUrl = typeof a.url === 'string' ? a.url.trim() : ''
      const hasUrl = rawUrl !== ''
      const searchId = typeof a.search_id === 'string' ? a.search_id.trim() : ''
      const hasSearchId = searchId !== ''
      const rawIndex = a.index
      const hasIndex = rawIndex !== undefined && rawIndex !== null
      if (hasUrl === true && (hasIndex === true || hasSearchId === true)) {
        throw new Error('bing_open needs url OR (search_id|index) — not both')
      }
      if (hasUrl === false && hasIndex === false && hasSearchId === false) {
        throw new Error('bing_open needs exactly one of url, index or search_id')
      }

      const notes = []
      const fail = (error, extra) => ({
        ok: false,
        url: hasUrl === true ? rawUrl : (typeof (extra && extra.url) === 'string' ? extra.url : ''),
        title: '',
        statusCode: 0,
        totalChars: 0,
        offset: 0,
        returnedChars: 0,
        truncated: false,
        text: '',
        status: 'error',
        error,
        ...(notes.length > 0 ? { normalized: [...notes] } : {}),
        ...(extra || {}),
      })

      let target = rawUrl
      if (hasUrl === false) {
        const entry = hasSearchId === true ? (searchLog.get(searchId) || null) : lastEntry
        if (entry === null) {
          return fail(hasSearchId === true ? 'unknown search_id; run a fresh bing_search first' : 'no previous bing_search results in this session; pass url instead')
        }
        if (hasIndex === false) {
          return fail('search_id requires index (1-based result number of that search)')
        }
        const i = Math.trunc(Number(rawIndex))
        if (Number.isFinite(i) === false || i < 1 || i > entry.targets.length) {
          return fail(`index ${String(rawIndex)} out of range (${entry.targets.length} results in that search)`)
        }
        target = entry.targets[i - 1]
      }

      const norm = normalizeGithubUrl(target)
      if (norm !== null) {
        notes.push(norm.note)
        target = norm.url
      }

      let parsed
      try {
        parsed = new URL(target)
      } catch {
        return fail('invalid URL')
      }
      if (parsed.protocol !== 'http:' && parsed.protocol !== 'https:') {
        return fail(`unsupported protocol ${parsed.protocol}`)
      }

      const maxChars = clampInt(a.maxChars, 100, MAX_MAX_CHARS, DEFAULT_MAX_CHARS)
      const timeoutMs = clampInt(a.timeout_ms, 3000, 60000, OPEN_TIMEOUT_MS)
      const timeout = AbortSignal.timeout(timeoutMs)
      const effective = exec.signal === undefined ? timeout : AbortSignal.any([exec.signal, timeout])

      const serpEngine = detectSerpEngine(parsed)
      if (serpEngine !== '') {
        return await serpResult(serpEngine, parsed, maxChars, effective, notes)
      }

      let res
      try {
        res = await fetch(parsed.href, { headers: OPEN_HEADERS, redirect: 'follow', signal: effective })
      } catch (error) {
        if (a.allowInsecureTls === true && isTlsError(error) === true) {
          try {
            res = await insecureFetch(parsed.href, OPEN_HEADERS, effective)
          } catch (error2) {
            return fail(friendlyError(error2, 0))
          }
        } else {
          const status = String(error && error.message ? error.message : '').includes('429') === true ? 'rate_limited' : 'error'
          return fail(friendlyError(error, 0), { status })
        }
      }

      const contentType = String(res.headers.get('content-type') || '')
      if (res.ok === false) {
        const status = res.status === 429 ? 'rate_limited' : 'error'
        return fail(friendlyError(undefined, res.status), { url: res.url, status, statusCode: res.status })
      }
      if (/text\/html|text\/plain|application\/xhtml\+xml|application\/xml/.test(contentType) === false) {
        return fail(`unsupported content type: ${contentType === '' ? '(unknown)' : contentType} — for JSON/API endpoints use http_request`, { url: res.url, statusCode: res.status })
      }

      const body = await readCapped(res, MAX_FETCH_BYTES)
      const isHtml = /text\/html|application\/xhtml\+xml/.test(contentType)
      const title = isHtml ? pageTitle(body) : ''
      if (isHtml === true) {
        const checkpoint = isCheckpointPage(body)
        if (checkpoint !== '') {
          const status = checkpoint.startsWith('baidu') === true ? 'captcha' : 'blocked'
          return fail(`拦截页（${checkpoint}）——这是反爬/人机验证页，不是目标内容；换来源、稍后重试，或用 archive_lookup 找历史快照`, { url: res.url, statusCode: res.status, title, status })
        }
      }

      let fullText = isHtml ? htmlToText(body) : body
      let status = 'ok'
      if (isHtml === true) {
        if (fullText.length < 400) {
          // JS-rendered pages often ship only a meta description; use it so the
          // model still gets something real instead of a nav-only skeleton.
          const desc = pageDescription(body)
          if (desc !== '') fullText = desc + '\n\n' + fullText
        }
        if (fullText.length === 0) {
          status = 'empty'
        } else if (fullText.length < 300) {
          const jsHint = /enable JavaScript|请开启 JavaScript|开启 JavaScript|requires JavaScript/i.test(body)
          const scriptLen = (body.match(/<script[\s\S]*?<\/script>/gi) || []).reduce((n, s) => n + s.length, 0)
          if (jsHint === true || scriptLen > 10000 || fullText.length / Math.max(1, body.length) < 0.02) {
            status = 'js_required'
          }
        }
      } else if (fullText.length === 0) {
        status = 'empty'
      }
      if (status === 'empty') {
        return fail(`提取到 0 字符（页面为空壳/纯 JS 渲染/被拦截）${title !== '' ? `；title="${title}"` : ''}；换来源或用 archive_lookup / http_request`, { url: res.url, statusCode: res.status, title, status })
      }

      const total = fullText.length
      const start = clampInt(a.offset, 0, Math.max(0, total - 1), 0)
      const chunk = fullText.slice(start, start + maxChars)
      return {
        ok: true,
        url: res.url,
        title,
        statusCode: res.status,
        totalChars: total,
        offset: start,
        returnedChars: chunk.length,
        truncated: start + chunk.length < total,
        text: chunk,
        status,
        ...(notes.length > 0 ? { normalized: [...notes] } : {}),
      }
    },
    presentCall(args) {
      if (typeof args !== 'object' || args === null) return undefined
      const label = typeof args.index === 'number' ? `#${args.index}` : (typeof args.url === 'string' ? args.url : '')
      if (label === '') return undefined
      return { card: 'generic', title: label, kind: 'fetch', rawInput: label }
    },
    presentResult(args, result) {
      if (result.isError) return undefined
      const meta = result.meta
      if (meta === undefined || typeof meta !== 'object' || meta === null) return undefined
      if (typeof meta.url !== 'string' || typeof meta.statusCode !== 'number' || typeof meta.truncated !== 'boolean') return undefined
      const title = typeof args === 'object' && args !== null
        ? (typeof args.url === 'string' && args.url !== '' ? args.url : (typeof args.index === 'number' ? `#${args.index}` : ''))
        : ''
      return {
        card: 'web',
        kind: 'fetch',
        title: title === '' ? meta.url : title,
        url: meta.url,
        statusCode: meta.statusCode,
        truncated: meta.truncated,
      }
    },
  })

  ctx.tools.register({
    name: 'csdn_search',
    description:
      'Search CSDN directly through its own so.csdn.net JSON API (no key): Chinese tech community articles, download resources, and CSDN\'s search ranking — the best channel for CSDN-exclusive content (博客园/知乎 miss it, Bing indexes it late). type: "all" (default), "blog" (articles only) or "doc" (download resources); page for pagination (the API returns ~30 per page). Every result carries author, date and view/comment stats; tag_lists arrive as related_searches. status: ok/filler/empty/captcha/rate_limited/error — captcha means CSDN WAF risk control, back off and switch channels. Pass search_id + index to bing_open to read a result. (v8.1)',
    parameters: {
      type: 'object',
      properties: {
        query: { type: 'string', description: 'The search query.' },
        count: { type: 'number', description: 'How many results to return, 1-20. Default 10.' },
        type: { type: 'string', enum: ['all', 'blog', 'doc'], description: 'Result type: all (default), blog (articles), doc (download resources).' },
        page: { type: 'number', description: 'Result page, 1-based. Default 1; the API serves ~30 items per page.' },
      },
      required: ['query'],
    },
    output: {
      schema: {
        type: 'object',
        additionalProperties: false,
        properties: {
          query: { type: 'string' },
          engine: { type: 'string' },
          type: { type: 'string', enum: ['all', 'blog', 'doc'] },
          page: { type: 'number' },
          search_id: { type: 'string' },
          status: { type: 'string', enum: ['ok', 'filler', 'empty', 'captcha', 'rate_limited', 'error'] },
          degraded: { type: 'boolean' },
          filler_detected: { type: 'boolean' },
          suspected: { type: 'boolean', description: 'word-hijack suspicion: best result shares only ONE query token' },
          retryable: { type: 'boolean' },
          session_degraded: { type: 'boolean' },
          cached: { type: 'boolean' },
          count: { type: 'number' },
          truncated: { type: 'boolean' },
          total: { type: 'number', description: 'server-side total match count' },
          query_rewrite: { type: 'string', description: 'the query CSDN actually searched, when rewritten' },
          session_hint: { type: 'string' },
          related_searches: { type: 'array', items: { type: 'string' }, description: 'related tag lists' },
          error: { type: 'string' },
          results: {
            type: 'array',
            items: {
              type: 'object',
              additionalProperties: false,
              properties: {
                title: { type: 'string' },
                url: { type: 'string' },
                snippet: { type: 'string' },
                date: { type: 'string' },
                author: { type: 'string' },
                source_type: { type: 'string', enum: ['blog', 'download'] },
                views: { type: 'number' },
                diggs: { type: 'number' },
                comments: { type: 'number' },
                index: { type: 'number' },
                domain: { type: 'string' },
                overlap: { type: 'number' },
              },
              required: ['title', 'url'],
            },
          },
        },
        required: ['query', 'engine', 'type', 'page', 'search_id', 'status', 'degraded', 'filler_detected', 'retryable', 'session_degraded', 'cached', 'count', 'truncated', 'total', 'results'],
      },
      render(_args, value) {
        const parts = [`CSDN (${value.type}, p${value.page}): ${value.count} result(s) for "${value.query}" (server total ${value.total}) [status=${value.status}${value.cached === true ? ', cached' : ''}${value.search_id !== '' ? `, search_id=${value.search_id}` : ''}].`]
        if (value.results.length === 0) {
          parts.push(value.error !== '' && value.error !== undefined ? `No results. ${value.error}` : 'CSDN returned no results for this query.')
        } else {
          parts.push(
            value.results
              .map((r) => {
                const meta = [
                  r.snippet,
                  r.date !== '' ? `(${r.date})` : '',
                  r.author !== '' ? `@${r.author}` : '',
                  r.source_type === 'download' ? '[资源]' : '',
                  r.views > 0 ? `${r.views}阅` : '',
                ].filter((x) => x !== '' && x !== undefined).join(' ')
                return `${r.index}. [${r.title}](${r.url})${meta === '' ? '' : ` — ${meta}`}`
              })
              .join('\n'),
          )
        }
        if (typeof value.query_rewrite === 'string' && value.query_rewrite !== '' && value.query_rewrite !== value.query) {
          parts.push(`CSDN 改写的查询词: ${value.query_rewrite}`)
        }
        if (value.status === 'captcha') parts.push('CSDN is showing a WAF captcha (risk control) — do NOT hammer it; wait, or switch channels (bing_search / csdn_search / ddg_search / web_search).')
        if (value.status === 'filler') parts.push('Note: results share nothing with the query — treat as filler and refine.')
        if (value.suspected === true) parts.push('SUSPECTED word-hijack: the best result shares only ONE query token. Verify domains before citing, or rephrase.')
        if (Array.isArray(value.related_searches) === true && value.related_searches.length > 0) {
          parts.push('相关标签: ' + value.related_searches.join(' | '))
        }
        if (value.session_degraded === true) {
          parts.push('WARNING: ' + (typeof value.session_hint === 'string' && value.session_hint !== '' ? value.session_hint : 'this engine is degraded for this session.'))
        }
        return [{ type: 'text', text: parts.join('\n\n') + '\n\nTo read a result, call bing_open with its url (CSDN article pages are mostly server-rendered; download pages may require login).' }]
      },
      presentationMeta(_args, value) {
        const sources = value.results.map((r) => {
          const src = { url: r.url }
          if (r.title !== '') src.title = r.title
          if (r.snippet !== '') src.snippet = r.snippet
          return src
        })
        return { sources, truncated: value.truncated === true }
      },
    },
    timeoutMs: 40000,
    isConcurrencySafe: () => true,
    async execute(args, exec) {
      const a = typeof args === 'object' && args !== null ? args : {}
      const query = typeof a.query === 'string' ? a.query.trim() : ''
      if (query === '') throw new Error('query must be a non-empty string')
      const safeCount = clampInt(a.count, 1, 20, 10)
      const type = ['all', 'blog', 'doc'].includes(a.type) === true ? a.type : 'all'
      const page = clampInt(a.page, 1, 50, 1)

      const cacheKey = JSON.stringify({ f: 'csdn', q: query, c: safeCount, t: type, p: page })
      const cached = cacheGet(cacheKey)
      if (cached !== null) return { ...cached, cached: true }

      let text = ''
      let payload = null
      try {
        const headers = { ...BROWSER_HEADERS, Referer: 'https://so.csdn.net/so/search/' }
        const timeout = AbortSignal.timeout(SEARCH_TIMEOUT_MS)
        const effective = exec.signal === undefined ? timeout : AbortSignal.any([exec.signal, timeout])
        const qs = new URLSearchParams({ q: query, t: type, p: String(page), platform: 'pc' })
        const res = await fetch('https://so.csdn.net/api/v3/search?' + qs.toString(), { headers, redirect: 'follow', signal: effective })
        text = await res.text()
        if (res.status === 429 || res.status === 503) throw new Error(`CSDN returned HTTP ${res.status}`)
        if (res.ok === false) throw new Error(`CSDN returned HTTP ${res.status}`)
        payload = JSON.parse(text)
      } catch (error) {
        const message = String(error && error.message ? error.message : error)
        const htmlShell = text.trimStart().startsWith('<') || text.includes('waf_captcha') || text.includes('cdn_cgi_bs_captcha')
        const status = htmlShell === true ? 'captcha'
          : message.includes('HTTP 429') === true || message.includes('HTTP 503') ? 'rate_limited'
          : message.includes('HTTP 403') ? 'captcha'
          : 'error'
        const breaker = noteSearchOutcome('csdn', status)
        return {
          query,
          engine: 'csdn',
          type,
          page,
          search_id: '',
          status,
          degraded: false,
          filler_detected: false,
          retryable: true,
          session_degraded: breaker.session_degraded,
          cached: false,
          count: 0,
          truncated: false,
          total: 0,
          results: [],
          error: htmlShell === true ? 'CSDN returned an HTML/WAF page instead of JSON — 风控拦截，稍后重试或换通道' : message,
          ...(breaker.hint !== '' ? { session_hint: breaker.hint } : {}),
        }
      }

      const parsed = parseCsdnApi(payload)
      const tokens = queryTokens(query)
      const { quoted, identifiers } = parseQuotedTokens(query)
      const mustTokens = [...quoted, ...identifiers]
      const assess = parsed.entries.length > 0 ? assessResults(query, parsed.entries, mustTokens) : { filler: false, suspected: false }
      let filler = assess.filler === true
      let suspected = assess.suspected === true
      if (suspected === true) {
        // Two-tier escalation, same as the bing/baidu paths (v7.0.4 P1-1).
        if (engineSuspect.get('csdn') === true) {
          filler = true
          suspected = false
          engineSuspect.set('csdn', false)
        } else {
          engineSuspect.set('csdn', true)
        }
      } else {
        engineSuspect.set('csdn', false)
      }
      const status = filler === true ? 'filler' : parsed.entries.length === 0 ? 'empty' : 'ok'
      const results = parsed.entries.slice(0, safeCount).map((r, i) => ({
        title: r.title,
        url: r.url,
        snippet: r.snippet,
        date: r.date,
        author: r.author,
        source_type: r.type === 'download' ? 'download' : 'blog',
        views: r.views,
        diggs: r.diggs,
        comments: r.comments,
        index: i + 1,
        domain: hostOf(r.url),
        overlap: resultOverlap(r, tokens),
      }))
      const id = rememberSearch({ query, engine: 'csdn', kind: 'web', targets: results.map((r) => r.url) })
      const breaker = noteSearchOutcome('csdn', status)
      const out = {
        query,
        engine: 'csdn',
        type,
        page,
        search_id: id,
        status,
        degraded: status === 'filler',
        filler_detected: status === 'filler',
        suspected: suspected === true,
        retryable: status !== 'ok',
        session_degraded: breaker.session_degraded,
        cached: false,
        count: results.length,
        truncated: parsed.entries.length > safeCount,
        total: parsed.total,
        results,
      }
      if (parsed.queryRewrite !== '') out.query_rewrite = parsed.queryRewrite
      if (breaker.hint !== '') out.session_hint = breaker.hint
      if (parsed.related.length > 0) out.related_searches = parsed.related
      cachePut(cacheKey, out)
      return out
    },
    presentCall(args) {
      if (typeof args === 'object' && args !== null && typeof args.query === 'string' && args.query.trim() !== '') {
        return { card: 'generic', title: args.query, kind: 'search', rawInput: args.query }
      }
      return undefined
    },
    presentResult(args, result) {
      if (result.isError) return undefined
      const meta = result.meta
      if (meta === undefined || typeof meta !== 'object' || meta === null || Array.isArray(meta.sources) === false) return undefined
      const title = typeof args === 'object' && args !== null && typeof args.query === 'string' && args.query.trim() !== '' ? args.query : 'CSDN search'
      return { card: 'web', kind: 'search', title, sources: meta.sources, truncated: meta.truncated === true }
    },
  })

  const GITHUB_KINDS = {
    repositories: {
      path: 'search/repositories',
      sorts: ['stars', 'forks', 'help-wanted-issues', 'updated'],
      item: (r) => ({
        title: String(r.full_name || ''),
        url: String(r.html_url || ''),
        description: typeof r.description === 'string' ? r.description : '',
        detail: [
          '★ ' + String(Number(r.stargazers_count) || 0),
          typeof r.language === 'string' && r.language !== '' ? r.language : '',
          typeof r.pushed_at === 'string' && r.pushed_at !== '' ? 'pushed ' + r.pushed_at.slice(0, 10) : '',
        ].filter((x) => x !== '').join(' · '),
      }),
    },
    issues: {
      path: 'search/issues',
      sorts: ['comments', 'reactions', 'created', 'updated'],
      item: (r) => ({
        title: String(r.title || ''),
        url: String(r.html_url || ''),
        description: typeof r.body === 'string' ? r.body.slice(0, 200) : '',
        detail: [
          'state=' + String(r.state || ''),
          'comments ' + String(Number(r.comments) || 0),
          typeof r.repository_url === 'string' ? r.repository_url.replace(/^https:\/\/api\.github\.com\/repos\//, '') : '',
        ].filter((x) => x !== '').join(' · '),
      }),
    },
    users: {
      path: 'search/users',
      sorts: ['followers', 'repositories', 'joined'],
      item: (r) => ({
        title: String(r.login || ''),
        url: String(r.html_url || ''),
        description: '',
        detail: String(r.type || ''),
      }),
    },
  }

  ctx.tools.register({
    name: 'github_search',
    description:
      'Search GitHub via the REST API (no scraping): kind "repositories" (default), "issues" or "users". Standard GitHub query syntax (repo:owner/name, language:python, stars:>100, quoted identifiers). THE channel for code identifiers, library names, error messages and domain-like strings — general web engines miss these. Unauthenticated search is rate-limited to 10 req/min; set the GITHUB_TOKEN env var to raise limits. (v7)',
    parameters: {
      type: 'object',
      properties: {
        query: { type: 'string', description: 'GitHub search query (GitHub search syntax).' },
        kind: { type: 'string', enum: ['repositories', 'issues', 'users'], description: 'What to search. Default repositories.' },
        sort: { type: 'string', description: 'Sort field: repositories stars|forks|updated; issues comments|reactions|created|updated; users followers|repositories|joined. Omit for best-match.' },
        order: { type: 'string', enum: ['asc', 'desc'], description: 'Sort direction. Default desc.' },
        per_page: { type: 'number', description: 'Results per page, 1-50. Default 10.' },
        page: { type: 'number', description: 'Page number, >= 1. Default 1.' },
      },
      required: ['query'],
    },
    output: {
      schema: {
        type: 'object',
        additionalProperties: false,
        properties: {
          ok: { type: 'boolean' },
          kind: { type: 'string' },
          query: { type: 'string' },
          total_count: { type: 'number' },
          count: { type: 'number' },
          page: { type: 'number' },
          error: { type: 'string' },
          results: {
            type: 'array',
            items: {
              type: 'object',
              additionalProperties: false,
              properties: {
                title: { type: 'string' },
                url: { type: 'string' },
                description: { type: 'string' },
                detail: { type: 'string' },
                index: { type: 'number' },
              },
              required: ['title', 'url'],
            },
          },
        },
        required: ['ok', 'kind', 'query', 'total_count', 'count', 'page', 'results'],
      },
      render(_args, value) {
        if (value.ok !== true) return [{ type: 'text', text: `GitHub search failed: ${value.error === '' ? 'unknown error' : value.error}` }]
        const head = `GitHub ${value.kind}: ${value.count} of ${value.total_count} result(s) for "${value.query}" (page ${value.page}).`
        if (value.results.length === 0) return [{ type: 'text', text: head + '\n\nNo results.' }]
        const lines = value.results.map((r) => {
          const d = r.detail !== '' ? ` — ${r.detail}` : ''
          const desc = r.description !== '' ? `\n   ${r.description}` : ''
          return `${r.index}. [${r.title}](${r.url})${d}${desc}`
        })
        return [{ type: 'text', text: head + '\n\n' + lines.join('\n') + '\n\nCite repository URLs as markdown links in your answer.' }]
      },
      presentationMeta(_args, value) {
        const sources = value.results.map((r) => {
          const src = { url: r.url }
          if (r.title !== '') src.title = r.title
          if (r.description !== '') src.snippet = r.description
          return src
        })
        return { sources, truncated: false }
      },
    },
    timeoutMs: 30000,
    isConcurrencySafe: () => true,
    async execute(args, exec) {
      const a = typeof args === 'object' && args !== null ? args : {}
      const query = typeof a.query === 'string' ? a.query.trim() : ''
      if (query === '') throw new Error('query must be a non-empty string')
      const kind = Object.hasOwn(GITHUB_KINDS, a.kind) === true ? a.kind : 'repositories'
      const conf = GITHUB_KINDS[kind]
      const perPage = clampInt(a.per_page, 1, 50, 10)
      const page = clampInt(a.page, 1, 10, 1)

      const base = { ok: false, kind, query, total_count: 0, count: 0, page, results: [], error: '' }
      const qs = new URLSearchParams({ q: query, per_page: String(perPage), page: String(page) })
      if (typeof a.sort === 'string' && conf.sorts.includes(a.sort) === true) {
        qs.set('sort', a.sort)
        qs.set('order', a.order === 'asc' ? 'asc' : 'desc')
      }
      const headers = {
        'User-Agent': BROWSER_HEADERS['User-Agent'],
        Accept: 'application/vnd.github+json',
        'X-GitHub-Api-Version': '2022-11-28',
      }
      const token = (typeof process === 'object' && process !== null && typeof process.env === 'object' && process.env !== null)
        ? (process.env.GITHUB_TOKEN || process.env.GH_TOKEN || '')
        : ''
      if (token !== '') headers.Authorization = 'Bearer ' + token

      const timeout = AbortSignal.timeout(SEARCH_TIMEOUT_MS)
      const effective = exec.signal === undefined ? timeout : AbortSignal.any([exec.signal, timeout])
      let res
      try {
        res = await fetch('https://api.github.com/' + conf.path + '?' + qs.toString(), { headers, redirect: 'follow', signal: effective })
      } catch (error) {
        return { ...base, error: friendlyError(error, 0) }
      }
      if (res.ok === false) {
        let detail = ''
        try {
          const body = await res.json()
          if (typeof body.message === 'string') detail = body.message
        } catch {}
        if (res.status === 403 || res.status === 429) {
          detail = 'GitHub API rate limit' + (token === '' ? ' (unauthenticated: 10 search requests/minute — set the GITHUB_TOKEN env var to raise limits)' : '') + (detail !== '' ? ': ' + detail : '')
        }
        return { ...base, error: `HTTP ${res.status}${detail !== '' ? ' — ' + detail : ''}` }
      }
      let data
      try {
        data = await res.json()
      } catch (error) {
        return { ...base, error: 'invalid JSON from GitHub API: ' + String(error && error.message ? error.message : error) }
      }
      const items = Array.isArray(data.items) === true ? data.items : []
      const results = items.map((r, i) => {
        const mapped = conf.item(r)
        return { title: mapped.title, url: mapped.url, description: mapped.description, detail: mapped.detail, index: i + 1 }
      })
      return {
        ok: true,
        kind,
        query,
        total_count: Number(data.total_count) || 0,
        count: results.length,
        page,
        results,
      }
    },
    presentCall(args) {
      if (typeof args === 'object' && args !== null && typeof args.query === 'string' && args.query.trim() !== '') {
        return { card: 'generic', title: args.query, kind: 'search', rawInput: args.query }
      }
      return undefined
    },
    presentResult(args, result) {
      if (result.isError) return undefined
      const meta = result.meta
      if (meta === undefined || typeof meta !== 'object' || meta === null || Array.isArray(meta.sources) === false) return undefined
      const title = typeof args === 'object' && args !== null && typeof args.query === 'string' && args.query.trim() !== '' ? args.query : 'GitHub search'
      return { card: 'web', kind: 'search', title, sources: meta.sources, truncated: false }
    },
  })

  ctx.tools.register({
    name: 'ddg_search',
    description:
      'Search DuckDuckGo directly via its server-rendered HTML endpoints (html/lite.duckduckgo.com — no key, no JS). Infrastructure-INDEPENDENT from cn.bing.com: when bing_search reports filler / suspected / locale_mismatch / session_degraded, switch here instead of rephrasing endlessly. Same contract: NUMBERED results, structured status, per-result overlap, search_id + index for bing_open. (v8)',
    parameters: {
      type: 'object',
      properties: {
        query: { type: 'string', description: 'The search query.' },
        count: { type: 'number', description: 'How many results to return, 1-20. Default 10.' },
      },
      required: ['query'],
    },
    output: {
      schema: {
        type: 'object',
        additionalProperties: false,
        properties: {
          query: { type: 'string' },
          engine: { type: 'string' },
          search_id: { type: 'string' },
          status: { type: 'string', enum: ['ok', 'filler', 'empty', 'captcha', 'rate_limited', 'error'] },
          degraded: { type: 'boolean' },
          filler_detected: { type: 'boolean' },
          suspected: { type: 'boolean' },
          locale_mismatch: { type: 'boolean' },
          retryable: { type: 'boolean' },
          session_degraded: { type: 'boolean' },
          cached: { type: 'boolean' },
          count: { type: 'number' },
          truncated: { type: 'boolean' },
          session_hint: { type: 'string' },
          error: { type: 'string' },
          results: {
            type: 'array',
            items: {
              type: 'object',
              additionalProperties: false,
              properties: {
                title: { type: 'string' },
                url: { type: 'string' },
                snippet: { type: 'string' },
                date: { type: 'string' },
                index: { type: 'number' },
                domain: { type: 'string' },
                overlap: { type: 'number' },
              },
              required: ['title', 'url'],
            },
          },
        },
        required: ['query', 'engine', 'search_id', 'status', 'degraded', 'filler_detected', 'retryable', 'session_degraded', 'cached', 'count', 'truncated', 'results'],
      },
      render(_args, value) {
        const parts = [`DuckDuckGo: ${value.count} result(s) for "${value.query}" [status=${value.status}${value.cached === true ? ', cached' : ''}${value.search_id !== '' ? `, search_id=${value.search_id}` : ''}].`]
        if (value.results.length === 0) {
          parts.push(value.error !== '' ? `No results. ${value.error}` : 'No results for this query.')
        } else {
          parts.push(
            value.results
              .map((r) => {
                const meta = [r.snippet, r.date !== '' ? `(${r.date})` : ''].filter((x) => x !== '' && x !== undefined).join(' ')
                return `${r.index}. [${r.title}](${r.url})${meta === '' ? '' : ` — ${meta}`}`
              })
              .join('\n'),
          )
        }
        if (value.status === 'filler') parts.push('Note: filler detected — results share nothing with the query; refine or switch channels.')
        if (value.suspected === true) parts.push('SUSPECTED word-hijack: the best result shares only ONE query token — verify domains before citing.')
        if (value.status === 'rate_limited') parts.push('DuckDuckGo anomaly detection answered 429/403 — back off, or switch channels.')
        if (value.session_degraded === true) {
          parts.push('WARNING: ' + (typeof value.session_hint === 'string' && value.session_hint !== '' ? value.session_hint : 'this engine is degraded for this session.'))
        }
        return [{ type: 'text', text: parts.join('\n\n') + '\n\nTo read a result, call bing_open with its url (search engines may block automated access).' }]
      },
      presentationMeta(_args, value) {
        const sources = value.results.map((r) => {
          const src = { url: r.url }
          if (r.title !== '') src.title = r.title
          if (r.snippet !== '') src.snippet = r.snippet
          return src
        })
        return { sources, truncated: value.truncated === true }
      },
    },
    timeoutMs: 45000,
    isConcurrencySafe: () => true,
    async execute(args, exec) {
      const a = typeof args === 'object' && args !== null ? args : {}
      const query = typeof a.query === 'string' ? a.query.trim() : ''
      if (query === '') throw new Error('query must be a non-empty string')
      const safeCount = clampInt(a.count, 1, 20, 10)

      const cacheKey = JSON.stringify({ f: 'ddg', q: query, c: safeCount })
      const cached = cacheGet(cacheKey)
      if (cached !== null) return { ...cached, cached: true }

      let out
      try {
        out = await fetchDdgSearch(query, safeCount, exec.signal)
      } catch (error) {
        const message = String(error && error.message ? error.message : error)
        const status = message.includes('HTTP 429') === true || message.includes('HTTP 403') === true ? 'rate_limited' : 'error'
        const breaker = noteSearchOutcome('ddg', 'empty')
        return {
          query,
          engine: 'ddg',
          search_id: '',
          status,
          degraded: false,
          filler_detected: false,
          retryable: true,
          session_degraded: breaker.session_degraded,
          cached: false,
          count: 0,
          truncated: false,
          results: [],
          error: message,
          ...(breaker.hint !== '' ? { session_hint: breaker.hint } : {}),
        }
      }

      const tokens = queryTokens(query)
      const { quoted, identifiers } = parseQuotedTokens(query)
      const mustTokens = [...quoted, ...identifiers]
      const assess = out.results.length > 0 ? assessResults(query, out.results, mustTokens) : { filler: false, suspected: false }
      let filler = assess.filler === true
      let suspected = assess.suspected === true
      if (suspected === true) {
        if (engineSuspect.get('ddg') === true) {
          filler = true
          suspected = false
          engineSuspect.set('ddg', false)
        } else {
          engineSuspect.set('ddg', true)
        }
      } else {
        engineSuspect.set('ddg', false)
      }
      const status = filler === true ? 'filler' : out.results.length === 0 ? 'empty' : 'ok'
      const results = out.results.map((r, i) => ({
        title: r.title,
        url: r.url,
        snippet: r.snippet,
        date: r.date,
        index: i + 1,
        domain: hostOf(r.url),
        overlap: resultOverlap(r, tokens),
      }))
      const id = rememberSearch({ query, engine: 'ddg', kind: 'web', targets: results.map((r) => r.url) })
      const breaker = noteSearchOutcome('ddg', status)
      const payload = {
        query,
        engine: 'ddg',
        search_id: id,
        status,
        degraded: status === 'filler',
        filler_detected: status === 'filler',
        suspected: suspected === true,
        locale_mismatch: localeMismatch(query, results),
        retryable: status !== 'ok',
        session_degraded: breaker.session_degraded,
        cached: false,
        count: results.length,
        truncated: out.truncated === true,
        results,
      }
      if (breaker.hint !== '') payload.session_hint = breaker.hint
      cachePut(cacheKey, payload)
      return payload
    },
    presentCall(args) {
      if (typeof args === 'object' && args !== null && typeof args.query === 'string' && args.query.trim() !== '') {
        return { card: 'generic', title: args.query, kind: 'search', rawInput: args.query }
      }
      return undefined
    },
    presentResult(args, result) {
      if (result.isError) return undefined
      const meta = result.meta
      if (meta === undefined || typeof meta !== 'object' || meta === null || Array.isArray(meta.sources) === false) return undefined
      const title = typeof args === 'object' && args !== null && typeof args.query === 'string' && args.query.trim() !== '' ? args.query : 'DuckDuckGo search'
      return { card: 'web', kind: 'search', title, sources: meta.sources, truncated: meta.truncated === true }
    },
  })

  ctx.tools.register({
    name: 'code_search',
    description:
      'Search CODE across public repositories line-by-line via the grep.app JSON API (free, no key). Sits BELOW github_search\'s repo/issue granularity: exact identifiers, error strings, decompiled/mirrored code fragments. Results carry repo · path with a prebuilt raw.githubusercontent target for bing_open. Be gentle: one call answers what a dozen bing_search calls cannot. (v8)',
    parameters: {
      type: 'object',
      properties: {
        query: { type: 'string', description: 'Code search query (exact identifier, error string, or quoted literal).' },
        count: { type: 'number', description: 'How many hits to return, 1-20. Default 10.' },
      },
      required: ['query'],
    },
    output: {
      schema: {
        type: 'object',
        additionalProperties: false,
        properties: {
          query: { type: 'string' },
          engine: { type: 'string' },
          search_id: { type: 'string' },
          status: { type: 'string', enum: ['ok', 'empty', 'rate_limited', 'error'] },
          total_count: { type: 'number' },
          count: { type: 'number' },
          retryable: { type: 'boolean' },
          session_degraded: { type: 'boolean' },
          cached: { type: 'boolean' },
          session_hint: { type: 'string' },
          error: { type: 'string' },
          results: {
            type: 'array',
            items: {
              type: 'object',
              additionalProperties: false,
              properties: {
                title: { type: 'string' },
                url: { type: 'string' },
                description: { type: 'string' },
                detail: { type: 'string' },
                index: { type: 'number' },
              },
              required: ['title', 'url'],
            },
          },
        },
        required: ['query', 'engine', 'search_id', 'status', 'total_count', 'count', 'retryable', 'session_degraded', 'cached', 'results'],
      },
      render(_args, value) {
        if (value.status === 'error' || value.status === 'rate_limited') {
          return [{ type: 'text', text: `code_search failed [status=${value.status}]: ${value.error === '' ? 'unknown error' : value.error}` }]
        }
        const head = `grep.app: ${value.count} of ${value.total_count} hit(s) for "${value.query}"${value.cached === true ? ' [cached]' : ''}${value.search_id !== '' ? ` [search_id=${value.search_id}]` : ''}.`
        if (value.results.length === 0) return [{ type: 'text', text: head + '\n\nNo code hits — try a shorter literal, or switch to github_search (repo/issue level).' }]
        const lines = value.results.map((r) => {
          const d = r.detail !== '' ? ` — ${r.detail}` : ''
          const desc = r.description !== '' ? `\n   ${r.description.replace(/\n/g, ' ')}` : ''
          return `${r.index}. [${r.title}](${r.url})${d}${desc}`
        })
        return [{ type: 'text', text: head + '\n\n' + lines.join('\n') + '\n\nOpen a hit with bing_open(search_id + index) to read the raw file.' }]
      },
      presentationMeta(_args, value) {
        const sources = value.results.map((r) => {
          const src = { url: r.url }
          if (r.title !== '') src.title = r.title
          if (r.description !== '') src.snippet = r.description
          return src
        })
        return { sources, truncated: false }
      },
    },
    timeoutMs: 30000,
    isConcurrencySafe: () => true,
    async execute(args, exec) {
      const a = typeof args === 'object' && args !== null ? args : {}
      const query = typeof a.query === 'string' ? a.query.trim() : ''
      if (query === '') throw new Error('query must be a non-empty string')
      const safeCount = clampInt(a.count, 1, 20, 10)

      const cacheKey = JSON.stringify({ f: 'grep', q: query, c: safeCount })
      const cached = cacheGet(cacheKey)
      if (cached !== null) return { ...cached, cached: true }

      const base = { query, engine: 'grep.app', search_id: '', status: 'error', total_count: 0, count: 0, retryable: true, session_degraded: engineDegraded.get('grep') === true, cached: false, results: [], error: '' }
      const timeout = AbortSignal.timeout(SEARCH_TIMEOUT_MS)
      const effective = exec.signal === undefined ? timeout : AbortSignal.any([exec.signal, timeout])
      let res
      try {
        res = await fetch('https://grep.app/api/search?q=' + encodeURIComponent(query), {
          headers: { ...OPEN_HEADERS, Accept: 'application/json, text/plain;q=0.9, */*;q=0.8', Referer: 'https://grep.app/' },
          redirect: 'follow',
          signal: effective,
        })
      } catch (error) {
        const breaker = noteSearchOutcome('grep', 'error')
        return { ...base, error: friendlyError(error, 0), ...(breaker.hint !== '' ? { session_hint: breaker.hint } : {}) }
      }
      if (res.ok === false) {
        const status = res.status === 429 || res.status === 403 ? 'rate_limited' : 'error'
        const breaker = noteSearchOutcome('grep', status)
        return { ...base, status, retryable: status === 'rate_limited', error: `grep.app answered HTTP ${res.status}`, ...(breaker.hint !== '' ? { session_hint: breaker.hint } : {}) }
      }
      let data
      try {
        data = await res.json()
      } catch (error) {
        const breaker = noteSearchOutcome('grep', 'error')
        return { ...base, error: 'invalid JSON from grep.app: ' + String(error && error.message ? error.message : error) }
      }
      const hits = data !== null && typeof data === 'object' && data.hits !== null && typeof data.hits === 'object' && Array.isArray(data.hits.hits) === true ? data.hits.hits : []
      const total = data !== null && typeof data === 'object' && data.hits !== null && typeof data.hits === 'object' ? Number(data.hits.total) || hits.length : hits.length
      const results = hits.slice(0, safeCount).map((h, i) => {
        const repo = typeof h.repo === 'string' ? h.repo : ''
        const path = typeof h.path === 'string' ? h.path : ''
        const branch = typeof h.branch === 'string' && h.branch !== '' ? h.branch : 'main'
        const content = h.content !== null && typeof h.content === 'object' && h.content !== undefined ? h.content : {}
        const line = Number(content.line) || 0
        const frag = typeof content.snippet === 'string' ? stripTags(content.snippet).replace(/\s+/g, ' ').trim().slice(0, 200) : ''
        return {
          title: repo !== '' && path !== '' ? `${repo} · ${path}` : `${repo}${path}`,
          url: repo !== '' ? `https://grep.app/search?q=${encodeURIComponent(query)}&filter[repo][0]=${encodeURIComponent(repo)}` : 'https://grep.app',
          description: frag,
          detail: `L${line} · ${branch}`,
          index: i + 1,
          _raw: branch !== '' && repo !== '' && path !== '' ? `https://raw.githubusercontent.com/${repo}/${branch}/${path}` : '',
        }
      })
      const id = rememberSearch({
        query,
        engine: 'grep.app',
        kind: 'code',
        targets: results.map((r) => (r._raw !== '' ? r._raw : r.url)),
      })
      const status = results.length === 0 ? 'empty' : 'ok'
      const breaker = noteSearchOutcome('grep', status)
      const payload = {
        query,
        engine: 'grep.app',
        search_id: id,
        status,
        total_count: total,
        count: results.length,
        retryable: results.length === 0,
        session_degraded: breaker.session_degraded,
        cached: false,
        results: results.map((r) => ({ title: r.title, url: r.url, description: r.description, detail: r.detail, index: r.index })),
      }
      if (breaker.hint !== '') payload.session_hint = breaker.hint
      cachePut(cacheKey, payload)
      return payload
    },
    presentCall(args) {
      if (typeof args === 'object' && args !== null && typeof args.query === 'string' && args.query.trim() !== '') {
        return { card: 'generic', title: args.query, kind: 'search', rawInput: args.query }
      }
      return undefined
    },
    presentResult(args, result) {
      if (result.isError) return undefined
      const meta = result.meta
      if (meta === undefined || typeof meta !== 'object' || meta === null || Array.isArray(meta.sources) === false) return undefined
      const title = typeof args === 'object' && args !== null && typeof args.query === 'string' && args.query.trim() !== '' ? args.query : 'code search'
      return { card: 'web', kind: 'search', title, sources: meta.sources, truncated: false }
    },
  })

  const HTTP_METHODS = new Set(['GET', 'POST', 'PUT', 'DELETE', 'PATCH', 'HEAD', 'OPTIONS'])

  ctx.tools.register({
    name: 'http_request',
    description:
      'Raw HTTP request probe, parallel to bing_open: JSON APIs, raw.githubusercontent.com, manifest files, endpoint debugging. Params: url; method (GET default; POST/PUT/DELETE/PATCH/HEAD/OPTIONS); headers (object); body (string, non-GET); timeout_ms (1000-60000); max_bytes (fetch cap, default 256KB); follow_redirects (default true); allow_insecure_tls; body_offset/body_max_chars to page through large bodies. Returns status, headers, content_type, body text and a json flag — NO readable-text extraction, so structured data survives intact. One-shot debugging probe, not a crawler framework. (v7)',
    parameters: {
      type: 'object',
      properties: {
        url: { type: 'string', description: 'Absolute http(s) URL.' },
        method: { type: 'string', description: 'HTTP method. Default GET.' },
        headers: { type: 'object', description: 'Extra request headers (string->string); merged over a browser-like default set.' },
        body: { type: 'string', description: 'Request body (sent as-is for non-GET/HEAD; default Content-Type application/json if not set).' },
        timeout_ms: { type: 'number', description: 'Request timeout, 1000-60000. Default 20000.' },
        max_bytes: { type: 'number', description: 'Maximum body bytes to fetch, 1024-10485760. Default 262144.' },
        follow_redirects: { type: 'boolean', description: 'Follow 3xx automatically. Default true.' },
        allow_insecure_tls: { type: 'boolean', description: 'Retry with certificate verification disabled on TLS errors. Default false.' },
        body_offset: { type: 'number', description: 'Character offset into the fetched body text. Default 0.' },
        body_max_chars: { type: 'number', description: 'Max body characters to return, 100-200000. Default 20000.' },
      },
      required: ['url'],
    },
    output: {
      schema: {
        type: 'object',
        additionalProperties: false,
        properties: {
          ok: { type: 'boolean' },
          status: { type: 'number' },
          statusText: { type: 'string' },
          url: { type: 'string' },
          method: { type: 'string' },
          content_type: { type: 'string' },
          headers: { type: 'object' },
          body: { type: 'string' },
          body_offset: { type: 'number' },
          body_returned_chars: { type: 'number' },
          body_total_chars: { type: 'number' },
          truncated: { type: 'boolean' },
          json: { type: 'boolean' },
          error: { type: 'string' },
        },
        required: ['ok', 'status', 'statusText', 'url', 'method', 'content_type', 'headers', 'body', 'body_offset', 'body_returned_chars', 'body_total_chars', 'truncated', 'json', 'error'],
      },
      render(_args, value) {
        if (value.status === 0) return [{ type: 'text', text: `HTTP request failed: ${value.error === '' ? 'unknown error' : value.error}` }]
        const head = `HTTP ${value.status}${value.statusText !== '' ? ' ' + value.statusText : ''} — ${value.method} ${value.url}${value.content_type !== '' ? ` [${value.content_type}]` : ''}${value.json === true ? ' (json)' : ''}${value.truncated === true ? ` [body chars ${value.body_offset}-${value.body_offset + value.body_returned_chars} of ${value.body_total_chars}]` : ''}`
        const note = value.ok !== true && value.error !== '' ? `\n\n${value.error}` : ''
        const bodyPart = value.body !== '' ? `\n\n${value.body}` : ''
        return [{ type: 'text', text: head + note + bodyPart }]
      },
    },
    timeoutMs: 90000,
    isConcurrencySafe: () => true,
    async execute(args, exec) {
      const a = typeof args === 'object' && args !== null ? args : {}
      const rawUrl = typeof a.url === 'string' ? a.url.trim() : ''
      let parsed
      try {
        parsed = new URL(rawUrl)
      } catch {
        throw new Error('http_request needs a valid absolute http(s) URL')
      }
      if (parsed.protocol !== 'http:' && parsed.protocol !== 'https:') {
        throw new Error(`unsupported protocol ${parsed.protocol}`)
      }
      const method = HTTP_METHODS.has(String(a.method || 'GET').toUpperCase()) === true ? String(a.method).toUpperCase() : 'GET'
      // JSON-API-first Accept (unlike bing_open's browser stance): endpoints
      // like api.github.com answer 403 HTML to a text/html Accept.
      const headers = { ...OPEN_HEADERS, Accept: 'application/json, text/plain;q=0.9, */*;q=0.8' }
      if (typeof a.headers === 'object' && a.headers !== null && Array.isArray(a.headers) === false) {
        for (const [k, v] of Object.entries(a.headers)) {
          if (typeof v === 'string' && k.length > 0) headers[k] = v
        }
      }
      const init = { method, headers, redirect: a.follow_redirects === false ? 'manual' : 'follow' }
      const hasBody = typeof a.body === 'string' && a.body !== '' && method !== 'GET' && method !== 'HEAD'
      if (hasBody === true) {
        init.body = a.body
        const ctKey = Object.keys(headers).find((k) => k.toLowerCase() === 'content-type')
        if (ctKey === undefined) headers['Content-Type'] = 'application/json'
      }

      const timeoutMs = clampInt(a.timeout_ms, 1000, 60000, 20000)
      const maxBytes = clampInt(a.max_bytes, 1024, 10485760, 262144)
      const timeout = AbortSignal.timeout(timeoutMs)
      const effective = exec.signal === undefined ? timeout : AbortSignal.any([exec.signal, timeout])

      const base = {
        ok: false,
        status: 0,
        statusText: '',
        url: parsed.href,
        method,
        content_type: '',
        headers: {},
        body: '',
        body_offset: 0,
        body_returned_chars: 0,
        body_total_chars: 0,
        truncated: false,
        json: false,
        error: '',
      }

      let res
      try {
        res = await fetch(parsed.href, { ...init, signal: effective })
      } catch (error) {
        if (a.allow_insecure_tls === true && isTlsError(error) === true) {
          try {
            res = await insecureFetch(parsed.href, headers, effective)
          } catch (error2) {
            return { ...base, error: friendlyError(error2, 0) }
          }
        } else {
          return { ...base, error: friendlyError(error, 0) }
        }
      }

      const headerObj = {}
      if (typeof res.headers.forEach === 'function') {
        res.headers.forEach((v, k) => { headerObj[k] = String(v) })
      }
      const contentType = String(res.headers.get('content-type') || '')
      let bodyText = ''
      if (method !== 'HEAD') bodyText = await readCapped(res, maxBytes)
      const bodyOffset = clampInt(a.body_offset, 0, Math.max(0, bodyText.length - 1), 0)
      const bodyMaxChars = clampInt(a.body_max_chars, 100, 200000, 20000)
      const bodyChunk = bodyText.slice(bodyOffset, bodyOffset + bodyMaxChars)
      let isJson = contentType.includes('json') === true
      if (isJson === false) {
        const t = bodyText.trim()
        if (t.startsWith('{') === true || t.startsWith('[') === true) {
          try { JSON.parse(t); isJson = true } catch {}
        }
      }
      const redirectNote = (res.status >= 300 && res.status < 400 && a.follow_redirects === false)
        ? '未跟随重定向（follow_redirects: false）；Location 在 headers 中'
        : ''
      return {
        ok: res.ok === true,
        status: res.status,
        statusText: String(res.statusText || ''),
        url: res.url || parsed.href,
        method,
        content_type: contentType,
        headers: headerObj,
        body: bodyChunk,
        body_offset: bodyOffset,
        body_returned_chars: bodyChunk.length,
        body_total_chars: bodyText.length,
        truncated: bodyOffset + bodyChunk.length < bodyText.length,
        json: isJson,
        error: res.ok === true ? redirectNote : (redirectNote !== '' ? redirectNote : `HTTP ${res.status}`),
      }
    },
    presentCall(args) {
      const label = typeof (args && args.url) === 'string' ? args.url : ''
      if (label === '') return undefined
      return { card: 'generic', title: label, kind: 'fetch', rawInput: label }
    },
  })

  ctx.tools.register({
    name: 'archive_lookup',
    description:
      'Query the Wayback Machine (archive.org) for a URL: capture timeline from the CDX index (timestamp, status code, mimetype), optionally fetch the readable text of one snapshot (fetch_snapshot, optional timestamp for nearest capture). Answers "when did this page/interface change or break" and recovers deleted pages. archive.org can be slow; keep limit modest (default 10). (v7)',
    parameters: {
      type: 'object',
      properties: {
        url: { type: 'string', description: 'The page/endpoint URL to look up.' },
        limit: { type: 'number', description: 'Snapshot count, 1-50. Default 10.' },
        order: { type: 'string', enum: ['asc', 'desc'], description: 'Timeline order. Default desc (latest first).' },
        fetch_snapshot: { type: 'boolean', description: 'Also fetch the readable text of one snapshot. Default false.' },
        timestamp: { type: 'string', description: 'yyyyMMddHHmmss — fetch_snapshot picks the capture nearest at-or-before this moment. Default: latest.' },
        max_chars: { type: 'number', description: 'Snapshot text characters, 100-50000. Default 8000.' },
      },
      required: ['url'],
    },
    output: {
      schema: {
        type: 'object',
        additionalProperties: false,
        properties: {
          ok: { type: 'boolean' },
          url: { type: 'string' },
          count: { type: 'number' },
          snapshots: {
            type: 'array',
            items: {
              type: 'object',
              additionalProperties: false,
              properties: {
                timestamp: { type: 'string' },
                original: { type: 'string' },
                statuscode: { type: 'string' },
                mimetype: { type: 'string' },
              },
              required: ['timestamp'],
            },
          },
          snapshot: {
            type: 'object',
            additionalProperties: false,
            properties: {
              timestamp: { type: 'string' },
              url: { type: 'string' },
              title: { type: 'string' },
              text: { type: 'string' },
              total_chars: { type: 'number' },
              truncated: { type: 'boolean' },
              note: { type: 'string' },
            },
            required: ['timestamp', 'url', 'title', 'text', 'total_chars', 'truncated'],
          },
          error: { type: 'string' },
        },
        required: ['ok', 'url', 'count', 'snapshots', 'error'],
      },
      render(_args, value) {
        if (value.ok !== true) return [{ type: 'text', text: `archive_lookup failed: ${value.error === '' ? 'unknown error' : value.error}` }]
        const lines = value.snapshots.map((s) => `- ${s.timestamp}  [${s.statuscode || '-'}]  ${s.mimetype || '-'}  https://web.archive.org/web/${s.timestamp}/${s.original}`)
        let text = `Wayback captures of ${value.url} (${value.count} shown, latest first):\n\n${lines.join('\n')}`
        if (value.snapshot !== undefined && value.snapshot !== null) {
          const s = value.snapshot
          const note = s.note !== '' ? `\n\n(${s.note})` : ''
          text += `\n\n# Snapshot ${s.timestamp}\nURL: ${s.url}\nTITLE: ${s.title}${note}\n\n${s.text}`
        }
        return [{ type: 'text', text }]
      },
    },
    timeoutMs: 90000,
    isConcurrencySafe: () => true,
    async execute(args, exec) {
      const a = typeof args === 'object' && args !== null ? args : {}
      const rawUrl = typeof a.url === 'string' ? a.url.trim() : ''
      if (rawUrl === '') throw new Error('archive_lookup needs a url')
      const base = { ok: false, url: rawUrl, count: 0, snapshots: [], error: '' }
      const limit = clampInt(a.limit, 1, 50, 10)
      const desc = a.order !== 'asc'

      const timeout = AbortSignal.timeout(SEARCH_TIMEOUT_MS)
      const effective = exec.signal === undefined ? timeout : AbortSignal.any([exec.signal, timeout])
      const qs = new URLSearchParams({
        url: rawUrl,
        output: 'json',
        fl: 'timestamp,original,statuscode,mimetype',
        collapse: 'timestamp:6',
        limit: desc === true ? String(-limit) : String(limit),
      })
      let res
      try {
        res = await fetch('https://web.archive.org/cdx/search/cdx?' + qs.toString(), { headers: OPEN_HEADERS, redirect: 'follow', signal: effective })
      } catch (error) {
        return { ...base, error: friendlyError(error, 0) }
      }
      if (res.ok === false) {
        return { ...base, error: `archive.org CDX answered HTTP ${res.status}` }
      }
      let rows
      try {
        rows = await res.json()
      } catch (error) {
        return { ...base, error: 'invalid JSON from CDX API: ' + String(error && error.message ? error.message : error) }
      }
      if (Array.isArray(rows) === false || rows.length < 2) {
        return { ...base, ok: true, error: '', snapshots: [] }
      }
      const snapshots = rows.slice(1).map((row) => ({
        timestamp: String(row[0] || ''),
        original: String(row[1] || rawUrl),
        statuscode: String(row[2] || ''),
        mimetype: String(row[3] || ''),
      }))
      const out = { ...base, ok: true, count: snapshots.length, snapshots }

      if (a.fetch_snapshot === true) {
        let pick = null
        const want = typeof a.timestamp === 'string' ? a.timestamp.replace(/\D/g, '') : ''
        if (want !== '') {
          let best = ''
          for (const s of snapshots) {
            if (s.timestamp <= want && s.timestamp > best) best = s.timestamp
          }
          if (best === '') best = snapshots.reduce((min, s) => (s.timestamp < min ? s.timestamp : min), snapshots[0].timestamp)
          pick = snapshots.find((s) => s.timestamp === best) || null
        } else {
          pick = snapshots.reduce((latest, s) => (s.timestamp > latest.timestamp ? s : latest), snapshots[0])
        }
        if (pick === null) return out
        const snapUrl = 'https://web.archive.org/web/' + pick.timestamp + '/' + pick.original
        const maxChars = clampInt(a.max_chars, 100, 50000, 8000)
        try {
          const snapTimeout = AbortSignal.timeout(30000)
          const snapSignal = exec.signal === undefined ? snapTimeout : AbortSignal.any([exec.signal, snapTimeout])
          const snapRes = await fetch(snapUrl, { headers: OPEN_HEADERS, redirect: 'follow', signal: snapSignal })
          if (snapRes.ok === false) {
            out.snapshot = { timestamp: pick.timestamp, url: snapUrl, title: '', text: '', total_chars: 0, truncated: false, note: `snapshot fetch answered HTTP ${snapRes.status}` }
            return out
          }
          const body = await readCapped(snapRes, 4 * 1024 * 1024)
          const contentType = String(snapRes.headers.get('content-type') || '')
          const isHtml = /text\/html|application\/xhtml\+xml/.test(contentType)
          const checkpoint = isHtml === true ? isCheckpointPage(body) : ''
          let text = isHtml === true ? htmlToText(body) : body
          let note = ''
          if (checkpoint !== '') {
            text = ''
            note = `快照内容是拦截页（${checkpoint}），未提取正文`
          } else if (text.length === 0) {
            note = '快照提取到 0 字符'
          }
          const full = text.length
          out.snapshot = {
            timestamp: pick.timestamp,
            url: snapRes.url || snapUrl,
            title: isHtml === true ? pageTitle(body) : '',
            text: text.slice(0, maxChars),
            total_chars: full,
            truncated: full > maxChars,
            ...(note !== '' ? { note } : {}),
          }
        } catch (error) {
          out.snapshot = { timestamp: pick.timestamp, url: snapUrl, title: '', text: '', total_chars: 0, truncated: false, note: friendlyError(error, 0) }
        }
      }
      return out
    },
    presentCall(args) {
      const label = typeof (args && args.url) === 'string' ? args.url : ''
      if (label === '') return undefined
      return { card: 'generic', title: label, kind: 'fetch', rawInput: label }
    },
  })
}

// Extra named exports are ignored by the Cordis loader; they exist so the
// test runner can import the pipeline directly from this same file.
module.exports = {
  name: 'tool-internet-viewer',
  inject: ['tools', 'systemPrompt'],
  apply,
  // search pipeline
  runBingSearch, runBingSearchImages, runBingSearchNews, fetchSearch, fetchSearchImages, fetchNewsSearch,
  finalizeSearch, finalizeError, rememberSearch, noteSearchOutcome, cacheGet, cachePut,
  // query analysis
  isDegraded, isFiller, overlapGate, assessResults, localeMismatch, queryTokens, parseQuotedTokens, extractSiteOperator,
  hostOf, sameSite, resultOverlap, clampInt,
  // request building / locale coherence (v7.0.4 P1-2)
  buildSearchRequest, acceptLanguageFor, resetCookieJar, resetBaiduJar,
  // breaker/cache/registry state (exposed for tests)
  engineStreak, engineErrorStreak, engineDegraded, engineHintSent, engineSuspect, searchLog, queryCache,
  // parsing
  parseBingHtml, parseBingRelated, parseBingRss, parseBingImages,
  parseBaiduSerp, parseSogouSerp, parseSo360Serp, serpEntriesFromAnchors,
  parseCsdnApi, cleanCsdnUrl, CSDN_TRACKING_PARAMS,
  snippetFromChunk, dateFromChunk, cleanSnippet, stripJsonFragments,
  decodeEntities, stripTags, unescapeUnicode, resolveBingUrl,
  // reader
  htmlToText, pageTitle, pageDescription, friendlyError, isTlsError, insecureFetch,
  normalizeGithubUrl, isCheckpointPage, detectSerpEngine, projectSource,
  // v8 first batch: ddg + news helpers
  resolveDdgUrl, parseDdgSerp, parseDdgLite, fetchDdgSearch,
}
