// Run with Playwright available on NODE_PATH and a local Chrome installation.
// These browser tests use only owned HTTP fixtures; they are not external OAuth E2E.
const { test, before, after, beforeEach, afterEach } = require('node:test');
const assert = require('node:assert/strict');
const http = require('node:http');
const fs = require('node:fs');
const path = require('node:path');
const { chromium } = require('playwright');

const root = path.resolve(__dirname, '../../../oauth-server/src/main/resources/static');
const state = 'pending_A.~=-1', grant = 'aaaaaaaa-bbbb-cccc-dddd-eeeeeeeeeeee';
let server, browser, context, page, origin, metadata, posts, metadataStatus;

before(async () => {
  server = http.createServer((request, response) => {
    response.setHeader('Cache-Control', 'no-store');
    response.setHeader('Content-Security-Policy', "default-src 'self'; script-src 'self'; style-src 'self'; font-src 'self'; connect-src 'self'; form-action 'self'; frame-ancestors 'none'");
    const url = new URL(request.url, origin);
    if (url.pathname === '/oauth/consent') {
      response.writeHead(metadataStatus, { 'Content-Type': 'application/json' });
      response.end(JSON.stringify(metadata));
    } else if (request.method === 'POST') {
      let body = '';
      request.on('data', chunk => body += chunk);
      request.on('end', () => {
        posts.push(new URLSearchParams(body));
        response.writeHead(200, { 'Content-Type': 'text/html' });
        response.end('<!doctype html><title>Posted</title>Decision received');
      });
    } else {
      const file = path.resolve(root, '.' + (url.pathname === '/consent' ? '/consent.html' : url.pathname));
      if (!file.startsWith(root + path.sep) || !fs.existsSync(file) || !fs.statSync(file).isFile()) {
        response.writeHead(404); response.end(); return;
      }
      const type = file.endsWith('.js') ? 'text/javascript' : file.endsWith('.css') ? 'text/css' : file.endsWith('.woff2') ? 'font/woff2' : 'text/html';
      response.writeHead(200, { 'Content-Type': type });
      fs.createReadStream(file).pipe(response);
    }
  });
  await new Promise(resolve => server.listen(0, '127.0.0.1', resolve));
  origin = `http://127.0.0.1:${server.address().port}`;
  browser = await chromium.launch({ channel: process.env.BROWSER_CHANNEL || 'chrome', headless: true });
});

after(async () => { if (browser) await browser.close(); if (server) await new Promise(r => server.close(r)); });
beforeEach(async () => {
  posts = []; metadataStatus = 200;
  metadata = { client_id: 'https://clients.example.test/meta?x=a&y=b', client_name: 'Test connector',
    client_host: 'client.example.test', metadata_host: 'clients.example.test', redirect_kind: 'web',
    state, submit_uri: '/oauth2/authorize', csrf_parameter: '_csrf', csrf_token: 'owned-fixture-csrf',
    scopes: ['read', 'write', 'offline_access'], granted_scopes: ['read', 'write'],
    account: { email: 'actor@example.invalid' }, tenant_required: true,
    connect_uri: 'https://app.example.test/connect', tenant_name: null };
  context = await browser.newContext();
  await context.route('https://app.example.test/**', route => route.fulfill({ contentType: 'text/html', body: '<title>Company picker</title>' }));
  page = await context.newPage();
});
afterEach(async () => { await context.close(); });
const visit = suffix => page.goto(`${origin}/consent?state=${encodeURIComponent(state)}${suffix || ''}`);

test('native handoff preserves state/client/scopes in query, without auto approval', async () => {
  await visit();
  await page.waitForURL('https://app.example.test/connect?**');
  const url = new URL(page.url());
  assert.equal(url.hash, '');
  assert.deepEqual([...url.searchParams.keys()], ['state', 'client_id', 'scope']);
  assert.equal(url.searchParams.get('state'), state);
  assert.equal(url.searchParams.get('client_id'), metadata.client_id);
  assert.equal(url.searchParams.get('scope'), 'read write offline_access');
  assert.equal(posts.length, 0);
});

test('missing native connect URI fails closed before navigation or approval', async () => {
  metadata.connect_uri = '';
  await visit('&tenant_choice=cancelled');
  await page.waitForFunction(() => document.title === 'Connection failed · Taska');
  assert.equal(page.url().startsWith(origin + '/consent?'), true);
  assert.equal(await page.getByRole('button', { name: 'Allow', exact: true }).count(), 0);
  assert.equal(posts.length, 0);
});

test('return requires explicit Allow and can narrow a previously remembered write scope', async () => {
  await visit(`&tenant_grant=${grant}&tenant_name=forged`);
  await page.getByText('It will work only in the company you chose.').waitFor();
  assert.equal(posts.length, 0);
  await page.locator('input[name="access"][value="read"]').check();
  if (process.env.TASKA_CONSENT_SCREENSHOT) await page.screenshot({ path: process.env.TASKA_CONSENT_SCREENSHOT });
  await page.getByRole('button', { name: 'Allow', exact: true }).click();
  await page.waitForURL('**/oauth2/authorize');
  assert.equal(posts.length, 1);
  assert.equal(posts[0].get('tenant_grant'), grant);
  assert.equal(posts[0].get('decision'), 'allow');
  assert.deepEqual(posts[0].getAll('scope'), ['read', 'offline_access']);
  assert.equal(posts[0].get('_csrf'), 'owned-fixture-csrf');
});

test('cancel presents Deny and a company choice without redirect; denial sends no grant', async () => {
  await visit('&tenant_choice=cancelled');
  await page.getByRole('button', { name: 'Choose a company', exact: true }).waitFor();
  assert.equal(page.url().startsWith(origin), true);
  assert.equal(await page.getByRole('button', { name: 'Allow', exact: true }).count(), 0);
  await page.getByRole('button', { name: 'Deny', exact: true }).click();
  await page.waitForURL('**/oauth2/authorize');
  assert.equal(posts[0].get('decision'), 'deny');
  assert.equal(posts[0].has('tenant_grant'), false);
  assert.deepEqual(posts[0].getAll('scope'), []);
});

test('cancel can resume company selection and invalid grants fail closed', async () => {
  await visit('&tenant_choice=cancelled');
  await page.getByRole('button', { name: 'Choose a company', exact: true }).click();
  await page.waitForURL('https://app.example.test/connect?**');
  await visit('&tenant_grant=invalid');
  await page.getByRole('heading', { name: /no longer valid/i }).waitFor();
  assert.equal(posts.length, 0);
});

test('classic consent stays on AS origin and never submits a tenant grant', async () => {
  metadata.tenant_required = false;
  await visit();
  await page.getByRole('button', { name: 'Allow', exact: true }).waitFor();
  assert.equal(page.url().startsWith(origin), true);
  await page.getByRole('button', { name: 'Allow', exact: true }).click();
  await page.waitForURL('**/oauth2/authorize');
  assert.equal(posts[0].has('tenant_grant'), false);
  assert.equal(posts[0].get('decision'), 'allow');
});
