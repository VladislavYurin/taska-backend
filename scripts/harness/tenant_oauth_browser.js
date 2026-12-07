// Real OAuth protocol against the owned harness applications. No shared user/session data.
const fs = require('node:fs');
const crypto = require('node:crypto');
const http = require('node:http');
const https = require('node:https');
const assert = require('node:assert/strict');
const { chromium } = require('playwright');

async function main() {
  const f = JSON.parse(fs.readFileSync(process.argv[2], 'utf8'));
  // Real loopback HTTPS reverse proxy. Browser redirects, Secure cookies and CSRF retain
  // the configured issuer; TLS is test-owned, and no shared ingress is used.
  const proxy = https.createServer({ key: fs.readFileSync(f.tlsKey), cert: fs.readFileSync(f.tlsCertificate) }, (request, response) => {
    const upstream = http.request(f.origin + request.url, { method: request.method, headers: request.headers }, incoming => {
      response.writeHead(incoming.statusCode, incoming.headers); incoming.pipe(response);
    });
    upstream.on('error', () => { response.writeHead(502); response.end(); });
    request.pipe(upstream);
  });
  await new Promise((resolve, reject) => { proxy.once('error', reject); proxy.listen(f.browserPort, '127.0.0.1', resolve); });
  const browser = await chromium.launch({ channel: process.env.BROWSER_CHANNEL || 'chrome', headless: true });
  const context = await browser.newContext({ ignoreHTTPSErrors: true });
  const browserOrigin = f.issuer;
  context.setDefaultTimeout(30000);
  const page = await context.newPage();
  let phase = 'registration';
  const expectStatus = (response, expected, label) => assert.equal(response.status, expected, `${label}: HTTP ${response.status}`);
  const form = async (path, body, headers = {}) => fetch(f.origin + path, { method: 'POST',
    headers: { 'Content-Type': 'application/x-www-form-urlencoded', ...headers }, body: new URLSearchParams(body) });
  const approve = async (state, token, tenant, key) => fetch(f.gateway + '/api/v1/auth/tenant-oauth-consents', {
    method: 'POST', headers: { 'Content-Type': 'application/json', Authorization: 'Bearer ' + token,
      'Idempotency-Key': key || crypto.randomUUID() }, body: JSON.stringify({ tenantId: tenant, authorizationRequestId: state }) });
  try {
    await context.route('https://app.owned.invalid/**', route => route.fulfill({ contentType: 'text/html', body: '<title>Owned company-picker contract</title>' }));
    await context.route('http://127.0.0.1:6276/**', route => route.fulfill({ contentType: 'text/html', body: '<title>Owned OAuth client callback</title>' }));
    const redirect = 'http://127.0.0.1:6276/oauth/callback';
    const registered = await fetch(f.origin + '/oauth/register', { method: 'POST',
      headers: { 'Content-Type': 'application/json' }, body: JSON.stringify({ client_name: 'Owned consent client',
        redirect_uris: [redirect], grant_types: ['authorization_code', 'refresh_token'], response_types: ['code'],
        token_endpoint_auth_method: 'none', scope: 'read write offline_access' }) });
    expectStatus(registered, 201, 'DCR');
    const client = (await registered.json()).client_id;
    const verifier = crypto.randomBytes(48).toString('base64url');
    const challenge = crypto.createHash('sha256').update(verifier).digest('base64url');
    async function authorize(state) {
      await page.goto(browserOrigin + '/oauth2/authorize?' + new URLSearchParams({ response_type: 'code', client_id: client,
        redirect_uri: redirect, scope: 'read write offline_access', state, code_challenge: challenge,
        code_challenge_method: 'S256', resource: 'https://mcp.owned.invalid/mcp' }));
    }
    phase = 'real account login';
    await authorize('owned-client-state-1');
    phase = 'login form loading';
    await page.locator('#signin-email').fill(f.email);
    await page.locator('#signin-password').fill(f.password);
    await page.waitForFunction(() => document.getElementById('signin-submit')?.hasAttribute('aria-disabled') === false);
    await page.locator('#signin-submit').click();
    phase = 'authenticated consent handoff';
    await page.waitForURL('https://app.owned.invalid/connect?**');
    const handoff = new URL(page.url());
    const state = handoff.searchParams.get('state');
    assert.equal(handoff.hash, '');
    assert.equal(handoff.searchParams.get('client_id'), client);
    assert.deepEqual(new Set(handoff.searchParams.get('scope').split(' ')), new Set(['read', 'write', 'offline_access']));
    phase = 'account and tenant binding';
    const wrong = await approve(state, f.mismatch, f.tenant);
    expectStatus(wrong, 403, 'different account');
    const problem = await wrong.json();
    assert.equal(problem.code || problem.details?.code, 'ACCOUNT_MISMATCH');
    const tenantMismatch = await approve(state, f.owner, f.otherTenant);
    expectStatus(tenantMismatch, 403, 'different tenant session');
    const key = crypto.randomUUID();
    const approved = await approve(state, f.owner, f.tenant, key);
    expectStatus(approved, 201, 'approval');
    const receipt = await approved.json();
    assert.equal(receipt.tenantId, f.tenant);
    const replay = await approve(state, f.owner, f.tenant, key);
    expectStatus(replay, 201, 'approval replay');
    assert.deepEqual(await replay.json(), receipt);
    expectStatus(await approve(state, f.other, f.otherTenant), 409, 'same account cannot fork another company');
    phase = 'grant preview and manual scope narrowing';
    await page.goto(browserOrigin + receipt.redirectPath);
    await page.getByText('It will work only in the company you chose.').waitFor();
    // A second GET previews the still-unclaimed grant. It cannot consume the final consent.
    await page.reload();
    await page.getByRole('button', { name: 'Allow', exact: true }).waitFor();
    await page.locator('input[name="access"][value="read"]').check();
    await page.getByRole('button', { name: 'Allow', exact: true }).click();
    await page.waitForURL(redirect + '?**');
    const callback = new URL(page.url());
    assert.equal(callback.searchParams.get('state'), 'owned-client-state-1');
    assert.ok(callback.searchParams.get('code'));
    assert.equal(callback.searchParams.has('error'), false);
    phase = 'real code exchange and tenant token binding';
    const exchanged = await form('/oauth2/token', { grant_type: 'authorization_code', client_id: client,
      code: callback.searchParams.get('code'), redirect_uri: redirect, code_verifier: verifier,
      resource: 'https://mcp.owned.invalid/mcp' });
    expectStatus(exchanged, 200, 'code exchange');
    const tokens = await exchanged.json();
    assert.ok(tokens.access_token);
    assert.ok(tokens.refresh_token);
    assert.equal(tokens.scope.split(' ').includes('write'), false);
    const basic = 'Basic ' + Buffer.from('auth-service:' + f.introspectionSecret).toString('base64');
    const introspection = await form('/oauth2/introspect', { token: tokens.access_token }, { Authorization: basic });
    expectStatus(introspection, 200, 'introspection');
    const facts = await introspection.json();
    assert.equal(facts.active, true);
    assert.equal(facts.sub, f.actor);
    assert.equal(facts.tenant_id, f.tenant);
    assert.equal(facts.scope.split(' ').includes('write'), false);
    const used = await approve(state, f.owner, f.tenant);
    expectStatus(used, 409, 'used authorization request');
    const refresh = await form('/oauth2/token', { grant_type: 'refresh_token', client_id: client,
      refresh_token: tokens.refresh_token, resource: 'https://mcp.owned.invalid/mcp' });
    expectStatus(refresh, 200, 'refresh');
    const rotated = await refresh.json();
    const rotatedFacts = await (await form('/oauth2/introspect', { token: rotated.access_token }, { Authorization: basic })).json();
    assert.equal(rotatedFacts.tenant_id, f.tenant);
    assert.equal(rotatedFacts.scope.split(' ').includes('write'), false);
    phase = 'cancel and deny without grant';
    await authorize('owned-client-state-2');
    await page.waitForURL('https://app.owned.invalid/connect?**');
    const cancelledState = new URL(page.url()).searchParams.get('state');
    await page.goto(browserOrigin + '/consent?state=' + encodeURIComponent(cancelledState) + '&tenant_choice=cancelled');
    await page.getByRole('button', { name: 'Choose a company', exact: true }).waitFor();
    await page.getByRole('button', { name: 'Deny', exact: true }).click();
    await page.waitForURL(redirect + '?**');
    const denied = new URL(page.url());
    assert.equal(denied.searchParams.get('error'), 'access_denied');
    assert.equal(denied.searchParams.get('state'), 'owned-client-state-2');
    expectStatus(await approve(cancelledState, f.owner, f.tenant), 409, 'denied request');
    fs.writeFileSync(f.output, JSON.stringify({ grant: receipt.grantId }), { mode: 0o600 });
    process.stdout.write(JSON.stringify({ browserLoginAndHandoff: 'PASS', accountMismatchAndTenantBinding: 'PASS',
      approvalReplayAndNoFork: 'PASS', previewAndManualNarrowing: 'PASS', codeAndRefreshTenantBinding: 'PASS',
      cancellationStatePreservation: 'PASS' }));
  } catch (error) {
    // Keep diagnostics private; never include query values, cookies, tokens or passwords in stdout.
    fs.writeFileSync(f.output + '.diagnostic.json', JSON.stringify({ phase, error: String(error),
      pagePath: new URL(page.url()).pathname, text: await page.locator('body').innerText().catch(() => '') }), { mode: 0o600 });
    throw new Error('Owned OAuth browser failed at ' + phase);
  } finally { await context.close(); await browser.close(); await new Promise(resolve => proxy.close(resolve)); }
}
main().catch(error => { console.error(error.message); process.exitCode = 1; });
