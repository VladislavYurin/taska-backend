const assert = require('node:assert/strict');
const { spawnSync } = require('node:child_process');
const { readFileSync } = require('node:fs');
const path = require('node:path');
const test = require('node:test');

const workflow = readFileSync(path.join(__dirname, '../../.github/workflows/deploy-stage.yml'), 'utf8');
const deploy = workflow.split('\n  stage-https:')[0];
const poll = deploy.slice(deploy.indexOf('DEPLOYMENT_ID=""'));
assert.ok(poll.startsWith('DEPLOYMENT_ID=""') && !poll.includes('compose.deploy'));

// Run only the polling portion of the step. The stub advances Bash's SECONDS without waiting.
function run(response) {
  const script = `
    set -euo pipefail
    BASE_URL=https://invalid.example
    TITLE=ours DOKPLOY_API_KEY=dummy DOKPLOY_COMPOSE_ID=test
    polls=0
    sleep() { polls=$((polls + 1)); SECONDS=$((SECONDS + $1)); }
    curl() { ${response}; }
    ${poll}
  `;
  const result = spawnSync('bash', ['-c', script], {
    encoding: 'utf8', env: {PATH: process.env.PATH}, timeout: 60000,
  });
  assert.ifError(result.error);
  assert.equal(result.stderr, '');
  return result;
}

test('a late success after 150 polls belongs to the original deployment, even after rename', () => {
  const result = run(`
    if (( polls == 0 )); then echo '[]'
    elif (( polls == 1 )); then echo '[{"title":"ours","deploymentId":"1","status":"running"}]'
    else
      status=running
      if (( polls >= 168 )); then status=done; fi
      printf '[{"title":"ours","deploymentId":"2","status":"error"},{"title":"changed","deploymentId":"1","status":"%s"}]' "$status"
    fi`);
  assert.equal(result.status, 0);
  assert.match(result.stdout, /queued/);
  assert.equal(result.stdout.match(/running/g).length, 167);
  assert.match(result.stdout, /done\s*$/);
});

test('terminal failures and a repeatedly missing deployment never pass', () => {
  for (const status of ['error', 'cancelled']) {
    const result = run(`echo '[{"title":"ours","deploymentId":"1","status":"${status}"}]'`);
    assert.equal(result.status, 1);
    assert.match(result.stdout, new RegExp('::error::.*' + status));
  }
  const gone = run(`if (( polls == 0 )); then echo '[{"title":"ours","deploymentId":"1","status":"running"}]'
    else echo '[{"title":"ours","deploymentId":"2","status":"done"}]'; fi`);
  assert.equal(gone.status, 1);
  assert.equal(gone.stdout.match(/missing/g).length, 3);
});

test('network failures consume the time budget and leave headroom for setup', () => {
  const result = run('return 28');
  assert.equal(result.status, 1);
  assert.match(result.stdout, /::error::.*45/);
  assert.ok(result.stdout.match(/::warning::/g).length >= 269);
  assert.match(deploy, /timeout-minutes: 60/);
});
