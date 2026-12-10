const fs = require('fs');
const path = require('path');

// ---- Configurable settings ----
const REGION = 'https://production-sfo.browserless.io';
const PROXY_PARAMS = '&proxy=residential&proxyCountry=lk';
const SITE_URL = 'https://meteo.gov.lk/observations/observation-report';
const LIST_PATH = '/api/observation-reports/public?limit=400';
const GOTO_TIMEOUT_MS = 60000;
const ATTEMPTS = 2;
const RETRY_WAIT_MS = 15000;
// -------------------------------

const TOKEN = process.env.BROWSERLESS_TOKEN;
if (!TOKEN) throw new Error('BROWSERLESS_TOKEN is missing');

const ENDPOINT = `${REGION}/stealth/bql?token=${TOKEN}${PROXY_PARAMS}`;

// "reject" skips images/fonts/styles so less proxy data is used
const QUERY = `
mutation Download($url: String!, $js: String!) {
  reject(type: [image, media, font, stylesheet]) { enabled }
  goto(url: $url, waitUntil: networkIdle, timeout: ${GOTO_TIMEOUT_MS}) { status }
  evaluate(content: $js, timeout: 60000) { value }
}`;

// Runs inside the page: gets the report list, downloads the newest PDF as base64
const PAGE_JS = `(async () => {
  const listRes = await fetch(${JSON.stringify(LIST_PATH)}, { cache: 'no-store' });
  if (!listRes.ok) return JSON.stringify({ ok: false, status: listRes.status, pdfUrl: listRes.url });
  const body = await listRes.json();
  const list = Array.isArray(body) ? body : body.data;
  if (!list || !list.length) return JSON.stringify({ ok: false, status: 'empty report list', pdfUrl: listRes.url });

  const report = list.slice().sort((a, b) => b.date.localeCompare(a.date))[0];
  const pdfUrl = location.origin + '/api/observation-reports/' + report._id + '/file';
  const res = await fetch(pdfUrl);
  if (!res.ok) return JSON.stringify({ ok: false, status: res.status, pdfUrl });

  const buf = new Uint8Array(await res.arrayBuffer());
  let bin = '';
  for (let i = 0; i < buf.length; i += 0x8000) {
    bin += String.fromCharCode.apply(null, buf.subarray(i, i + 0x8000));
  }
  return JSON.stringify({ ok: true, pdfUrl, date: report.date.slice(0, 10), b64: btoa(bin) });
})()`;

async function downloadOnce() {
  const res = await fetch(ENDPOINT, {
    method: 'POST',
    headers: { 'Content-Type': 'application/json' },
    body: JSON.stringify({
      query: QUERY,
      operationName: 'Download',
      variables: { url: SITE_URL, js: PAGE_JS },
    }),
    signal: AbortSignal.timeout(150000),
  });
  if (!res.ok) throw new Error(`Browserless HTTP ${res.status}: ${(await res.text()).slice(0, 200)}`);

  const json = await res.json();
  if (json.errors) throw new Error(`BQL errors: ${JSON.stringify(json.errors).slice(0, 300)}`);

  const raw = json.data?.evaluate?.value;
  if (!raw) throw new Error(`Empty result (goto status ${json.data?.goto?.status})`);

  const out = JSON.parse(raw);
  if (!out.ok) throw new Error(`PDF fetch failed: status ${out.status} for ${out.pdfUrl}`);

  const pdf = Buffer.from(out.b64, 'base64');
  if (pdf.subarray(0, 4).toString() !== '%PDF') throw new Error('Downloaded file is not a PDF');
  console.log(`Downloaded ${pdf.length} bytes (report date ${out.date}) from ${out.pdfUrl}`);
  return { pdf, date: out.date };
}

async function main() {
  let lastErr;
  for (let i = 1; i <= ATTEMPTS; i++) {
    try {
      const { pdf, date } = await downloadOnce();
      // Saved under the report's own date, so an old report is never labelled as today's
      const dst = path.join('reports', date, `weather-${date}.pdf`);
      fs.mkdirSync(path.dirname(dst), { recursive: true });
      fs.writeFileSync(dst, pdf);
      console.log(`PDF saved to: ${dst}`);
      return;
    } catch (e) {
      lastErr = e;
      console.log(`Attempt ${i} failed: ${e.message}`);
      if (/HTTP 40[13]/.test(e.message)) break; // quota or auth problem: retrying only wastes units
      if (i < ATTEMPTS) await new Promise(r => setTimeout(r, RETRY_WAIT_MS));
    }
  }
  console.error('Download failed.');
  process.exit(1);
}

main();
