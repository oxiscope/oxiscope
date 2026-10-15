import { build } from 'esbuild';
import { chromium } from 'playwright';
import { createServer } from 'node:http';
const dsn = process.env.SENTRY_DSN;
if (!dsn) throw new Error('SENTRY_DSN required');
const bundle = await build({ entryPoints: ['browser-entry.ts'], bundle: true, write: false, format: 'iife', platform: 'browser' });
const server = createServer((req, res) => {
  res.setHeader('Content-Type', req.url === '/sdk.js' ? 'application/javascript' : 'text/html');
  res.end(req.url === '/sdk.js' ? bundle.outputFiles[0].contents : '<!doctype html><title>Oxiscope SDK harness</title><script src="/sdk.js"></script>');
});
await new Promise<void>(resolve => server.listen(0, '127.0.0.1', resolve));
let browser;
try {
  browser = await chromium.launch({ headless: true });
  const page = await browser.newPage();
  const address = server.address();
  if (!address || typeof address === 'string') throw new Error('No browser fixture port');
  await page.goto(`http://127.0.0.1:${address.port}`);
  const result = await page.evaluate(dsn => (window as any).sendEvents(dsn), dsn);
  console.log(JSON.stringify(result));
} finally {
  await browser?.close();
  await new Promise<void>((resolve, reject) => server.close(err => err ? reject(err) : resolve()));
}
