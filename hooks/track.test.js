const test = require('node:test');
const assert = require('node:assert/strict');
const { spawnSync } = require('node:child_process');
const fs = require('node:fs');
const os = require('node:os');
const path = require('node:path');

const TRACK_PATH = path.join(__dirname, 'track.js');

function runTrack(stdinJson, { home, env = {}, argv = [] } = {}) {
  const result = spawnSync(process.execPath, [TRACK_PATH, ...argv], {
    input: stdinJson,
    encoding: 'utf-8',
    env: {
      PATH: process.env.PATH,
      HOME: home,
      ...env,
    },
    timeout: 15_000,
  });
  return result;
}

function queueDir(home) {
  return path.join(home, '.config', 'devclocked', 'claude-hook-queue');
}

function readQueuedInputs(home) {
  const dir = queueDir(home);
  let names = [];
  try {
    names = fs.readdirSync(dir).filter((name) => name.endsWith('.json'));
  } catch {
    return [];
  }
  return names
    .sort()
    .map((name) => JSON.parse(fs.readFileSync(path.join(dir, name), 'utf-8')).input);
}

test('track.js enqueues each supported hook event from stdin', () => {
  const home = fs.mkdtempSync(path.join(os.tmpdir(), 'devclocked-claude-track-test-'));
  const events = [
    { hook_event_name: 'SessionStart', session_id: 's1', source: 'startup', model: 'claude-opus-4-6' },
    { hook_event_name: 'UserPromptSubmit', session_id: 's1' },
    { hook_event_name: 'PostToolUse', session_id: 's1', tool_name: 'Edit', tool_input: { file_path: '/tmp/a.ts' } },
    { hook_event_name: 'Stop', session_id: 's1', transcript_path: 'relative/private-transcript.jsonl', prompt: 'planted private prompt' },
    { hook_event_name: 'SubagentStart', session_id: 's1', agent_id: 'a1', agent_type: 'Explore' },
    { hook_event_name: 'SubagentStop', session_id: 's1', agent_id: 'a1' },
    { hook_event_name: 'SessionEnd', session_id: 's1' },
  ];

  for (const event of events) {
    const result = runTrack(JSON.stringify(event), { home });
    assert.equal(result.status, 0, `track.js should exit 0 for ${event.hook_event_name}: ${result.stderr}`);
    assert.equal(result.stdout, '{}');
  }

  const inputs = readQueuedInputs(home);
  assert.equal(inputs.length, events.length);
  const queuedEvents = inputs.map((input) => input.hook_event_name).sort();
  assert.deepEqual(queuedEvents, events.map((event) => event.hook_event_name).sort());

  for (const input of inputs) {
    assert.ok(input.devclocked_capture, 'capture metadata is stamped at enqueue time');
    assert.equal(input.devclocked_capture.remote, false);
    assert.equal(input.devclocked_capture.bridge_session_id, null);
    assert.ok(input.devclocked_capture.captured_at);
    assert.equal(Object.hasOwn(input, 'transcript_path'), false);
    assert.equal(Object.hasOwn(input, 'prompt'), false);
  }
});

test('track.js captures CLAUDE_CODE_REMOTE + bridge session id from the hook env', () => {
  const home = fs.mkdtempSync(path.join(os.tmpdir(), 'devclocked-claude-track-test-'));
  const result = runTrack(
    JSON.stringify({ hook_event_name: 'UserPromptSubmit', session_id: 's2' }),
    {
      home,
      env: {
        CLAUDE_CODE_REMOTE: 'true',
        CLAUDE_CODE_BRIDGE_SESSION_ID: 'bridge-7',
      },
    }
  );
  assert.equal(result.status, 0);

  const inputs = readQueuedInputs(home);
  assert.equal(inputs.length, 1);
  assert.equal(inputs[0].devclocked_capture.remote, true);
  assert.equal(inputs[0].devclocked_capture.bridge_session_id, 'bridge-7');
});

test('track.js marks harness-injected prompts and still drops the prompt text', () => {
  const home = fs.mkdtempSync(path.join(os.tmpdir(), 'devclocked-claude-track-test-'));
  const prompts = {
    typed: 'please refactor the parser',
    task: '<task-notification>\n<task-id>b1</task-id>\n</task-notification>',
    reminder: '<system-reminder>\nTodo list is empty\n</system-reminder>',
  };
  for (const [sessionId, prompt] of Object.entries(prompts)) {
    const result = runTrack(JSON.stringify({ hook_event_name: 'UserPromptSubmit', session_id: sessionId, prompt }), { home });
    assert.equal(result.status, 0);
  }

  const bySession = Object.fromEntries(readQueuedInputs(home).map((input) => [input.session_id, input]));
  assert.equal(bySession.typed.devclocked_capture.synthetic_prompt, false);
  assert.equal(bySession.task.devclocked_capture.synthetic_prompt, true);
  assert.equal(bySession.reminder.devclocked_capture.synthetic_prompt, true);
  for (const input of Object.values(bySession)) {
    assert.equal(Object.hasOwn(input, 'prompt'), false);
  }
});

test('track.js falls back to the argv event name when stdin omits it', () => {
  const home = fs.mkdtempSync(path.join(os.tmpdir(), 'devclocked-claude-track-test-'));
  const result = runTrack(JSON.stringify({ session_id: 's3' }), { home, argv: ['SessionStart'] });
  assert.equal(result.status, 0);

  const inputs = readQueuedInputs(home);
  assert.equal(inputs.length, 1);
  assert.equal(inputs[0].hook_event_name, 'SessionStart');
});

test('track.js exits cleanly on empty and malformed stdin without enqueueing', () => {
  const home = fs.mkdtempSync(path.join(os.tmpdir(), 'devclocked-claude-track-test-'));

  const empty = runTrack('', { home });
  assert.equal(empty.status, 0);
  assert.equal(empty.stdout, '{}');

  const malformed = runTrack('not-json{', { home });
  assert.equal(malformed.status, 0);
  assert.equal(malformed.stdout, '{}');

  assert.equal(readQueuedInputs(home).length, 0);
});

// Grok Build's stdin as documented in its bundled 10-hooks.md: camelCase keys,
// snake_case event value. The event name reaches track.js through argv.
const GROK_PROMPT = JSON.stringify({
  hookEventName: 'user_prompt_submit',
  sessionId: 'grok-1',
  cwd: '/tmp',
  workspaceRoot: '/tmp',
  prompt: 'hi',
});

// What Grok Build 1.0.13 actually sends, captured from a real run with ids and
// paths scrubbed: the camelCase keys plus snake_case aliases.
const GROK_TRANSCRIPT = '/tmp/grok/sessions/grok-1/updates.jsonl';
const GROK_SESSION_START = JSON.stringify({
  hookEventName: 'session_start',
  sessionId: 'grok-1',
  cwd: '/tmp/work',
  workspaceRoot: '/tmp/work',
  timestamp: '2026-01-01T00:00:00.000000+00:00',
  permissionMode: 'default',
  source: 'new',
  hook_event_name: 'session_start',
  session_id: 'grok-1',
  permission_mode: 'default',
});
const GROK_USER_PROMPT = JSON.stringify({
  hookEventName: 'user_prompt_submit',
  sessionId: 'grok-1',
  cwd: '/tmp/work',
  workspaceRoot: '/tmp/work',
  timestamp: '2026-01-01T00:00:01.000000+00:00',
  transcriptPath: GROK_TRANSCRIPT,
  promptId: 'prompt-1',
  permissionMode: 'default',
  prompt: 'say ok',
  hook_event_name: 'user_prompt_submit',
  session_id: 'grok-1',
  transcript_path: GROK_TRANSCRIPT,
  permission_mode: 'default',
});
const GROK_STOP = JSON.stringify({
  hookEventName: 'stop',
  sessionId: 'grok-1',
  cwd: '/tmp/work',
  workspaceRoot: '/tmp/work',
  timestamp: '2026-01-01T00:00:02.000000+00:00',
  transcriptPath: GROK_TRANSCRIPT,
  promptId: 'prompt-1',
  permissionMode: 'default',
  reason: 'end_turn',
  stopHookActive: false,
  lastAssistantMessage: 'ok',
  backgroundTasks: [],
  sessionCrons: [],
  hook_event_name: 'stop',
  session_id: 'grok-1',
  transcript_path: GROK_TRANSCRIPT,
  permission_mode: 'default',
});
const GROK_SESSION = [
  ['SessionStart', 'session_start', GROK_SESSION_START],
  ['UserPromptSubmit', 'user_prompt_submit', GROK_USER_PROMPT],
  ['Stop', 'stop', GROK_STOP],
];

function grokLogLines(home) {
  const logDir = path.join(home, '.config', 'devclocked', 'claude-hook-logs');
  let text = '';
  try {
    text = fs.readdirSync(logDir).map((name) => fs.readFileSync(path.join(logDir, name), 'utf-8')).join('');
  } catch {
    return [];
  }
  return text.split('\n').filter((line) => line.includes('Skipped a hook run by Grok Build'));
}

for (const grokVar of ['GROK_SESSION_ID', 'GROK_HOOK_EVENT']) {
  test(`track.js enqueues nothing when Grok Build runs the hook (${grokVar})`, () => {
    const home = fs.mkdtempSync(path.join(os.tmpdir(), 'devclocked-claude-track-test-'));
    const result = runTrack(GROK_STOP, { home, env: { [grokVar]: 'grok-value' }, argv: ['Stop'] });
    assert.equal(result.status, 0, result.stderr);
    assert.equal(result.stdout, '{}');
    assert.equal(readQueuedInputs(home).length, 0);
    const lines = grokLogLines(home);
    assert.equal(lines.length, 1);
    assert.doesNotMatch(lines.join(''), /grok-1|grok-value/);
  });

  test(`track.js enqueues nothing for a camelCase-only Grok payload (${grokVar})`, () => {
    const home = fs.mkdtempSync(path.join(os.tmpdir(), 'devclocked-claude-track-test-'));
    const result = runTrack(GROK_PROMPT, { home, env: { [grokVar]: 'grok-value' }, argv: ['UserPromptSubmit'] });
    assert.equal(result.status, 0, result.stderr);
    assert.equal(result.stdout, '{}');
    assert.equal(readQueuedInputs(home).length, 0);
    assert.equal(grokLogLines(home).length, 1);
  });

  test(`track.js still tracks a real Claude Code hook that inherits ${grokVar}`, () => {
    const home = fs.mkdtempSync(path.join(os.tmpdir(), 'devclocked-claude-track-test-'));
    const result = runTrack(
      JSON.stringify({ hook_event_name: 'UserPromptSubmit', session_id: 's-child', prompt: 'hi' }),
      { home, env: { CLAUDECODE: '1', [grokVar]: 'abc' }, argv: ['UserPromptSubmit'] },
    );
    assert.equal(result.status, 0, result.stderr);
    assert.equal(result.stdout, '{}');
    const inputs = readQueuedInputs(home);
    assert.equal(inputs.length, 1);
    assert.equal(inputs[0].session_id, 's-child');
    assert.equal(grokLogLines(home).length, 0);
  });
}

test('track.js enqueues nothing for a real Grok session and logs the skip once', () => {
  const home = fs.mkdtempSync(path.join(os.tmpdir(), 'devclocked-claude-track-test-'));
  for (const [argvEvent, grokEvent, stdin] of GROK_SESSION) {
    const result = runTrack(stdin, {
      home,
      env: { GROK_SESSION_ID: 'grok-1', GROK_HOOK_EVENT: grokEvent },
      argv: [argvEvent],
    });
    assert.equal(result.status, 0, result.stderr);
    assert.equal(result.stdout, '{}');
  }
  assert.equal(readQueuedInputs(home).length, 0);
  assert.equal(grokLogLines(home).length, 1);
});

test('track.js skips empty and malformed stdin when a Grok variable is set', () => {
  const home = fs.mkdtempSync(path.join(os.tmpdir(), 'devclocked-claude-track-test-'));
  for (const stdin of ['', 'not-json{']) {
    const result = runTrack(stdin, { home, env: { GROK_HOOK_EVENT: 'stop' }, argv: ['Stop'] });
    assert.equal(result.status, 0, result.stderr);
    assert.equal(result.stdout, '{}');
  }
  assert.equal(readQueuedInputs(home).length, 0);
  assert.equal(grokLogLines(home).length, 2);
});

test('track.js treats an empty Grok variable as unset', () => {
  const home = fs.mkdtempSync(path.join(os.tmpdir(), 'devclocked-claude-track-test-'));
  const result = runTrack(GROK_PROMPT, { home, env: { GROK_SESSION_ID: '', GROK_HOOK_EVENT: '' }, argv: ['UserPromptSubmit'] });
  assert.equal(result.status, 0, result.stderr);
  assert.equal(readQueuedInputs(home).length, 1);
  assert.equal(grokLogLines(home).length, 0);
});

test('track.js handles a Grok-shaped payload with no Grok variable as before', () => {
  const home = fs.mkdtempSync(path.join(os.tmpdir(), 'devclocked-claude-track-test-'));
  const result = runTrack(GROK_PROMPT, { home, argv: ['UserPromptSubmit'] });
  assert.equal(result.status, 0, result.stderr);
  assert.equal(result.stdout, '{}');
  const inputs = readQueuedInputs(home);
  assert.equal(inputs.length, 1);
  assert.equal(inputs[0].hook_event_name, 'UserPromptSubmit');
  assert.equal(grokLogLines(home).length, 0);
});

test('track.js logs a Grok skip once per Grok session', () => {
  const home = fs.mkdtempSync(path.join(os.tmpdir(), 'devclocked-claude-track-test-'));
  for (let i = 0; i < 3; i += 1) {
    const result = runTrack(GROK_USER_PROMPT, { home, env: { GROK_SESSION_ID: 'grok-a' }, argv: ['UserPromptSubmit'] });
    assert.equal(result.status, 0, result.stderr);
    assert.equal(result.stdout, '{}');
  }
  assert.equal(grokLogLines(home).length, 1);

  const second = runTrack(GROK_USER_PROMPT, { home, env: { GROK_SESSION_ID: 'grok-b' }, argv: ['UserPromptSubmit'] });
  assert.equal(second.status, 0, second.stderr);
  assert.equal(grokLogLines(home).length, 2);
  assert.equal(readQueuedInputs(home).length, 0);
});

test('track.js returns {} and exits 0 for a Grok hook when HOME is read-only', () => {
  const home = fs.mkdtempSync(path.join(os.tmpdir(), 'devclocked-claude-track-test-'));
  fs.chmodSync(home, 0o500);
  try {
    const result = runTrack(GROK_STOP, { home, env: { GROK_SESSION_ID: 'grok-ro' }, argv: ['Stop'] });
    assert.equal(result.status, 0, result.stderr);
    assert.equal(result.stdout, '{}');
    assert.equal(readQueuedInputs(home).length, 0);
  } finally {
    fs.chmodSync(home, 0o700);
  }
});

test('track.js still enqueues when no Grok variable is set', () => {
  const home = fs.mkdtempSync(path.join(os.tmpdir(), 'devclocked-claude-track-test-'));
  const result = runTrack(JSON.stringify({ hook_event_name: 'UserPromptSubmit', session_id: 's-normal' }), { home });
  assert.equal(result.status, 0, result.stderr);
  assert.equal(readQueuedInputs(home).length, 1);
});

test('track.js marks Demuxx agent-sent prompts and drops their text (DEV-1423)', () => {
  const home = fs.mkdtempSync(path.join(os.tmpdir(), 'devclocked-claude-track-test-'));
  const prompts = {
    tagged: '[demuxx:auto v1 kind=thread]\nsecret agent body',
    mention: 'please look at [demuxx:auto v1 kind=thread] secret human body',
  };
  for (const [sessionId, prompt] of Object.entries(prompts)) {
    const result = runTrack(JSON.stringify({ hook_event_name: 'UserPromptSubmit', session_id: sessionId, prompt }), { home });
    assert.equal(result.status, 0);
  }

  const queued = readQueuedInputs(home);
  const bySession = Object.fromEntries(queued.map((input) => [input.session_id, input]));
  assert.equal(bySession.tagged.devclocked_capture.synthetic_prompt, true);
  assert.equal(bySession.mention.devclocked_capture.synthetic_prompt, false);
  const raw = fs.readdirSync(queueDir(home)).map((name) => fs.readFileSync(path.join(queueDir(home), name), 'utf-8')).join('\n');
  assert.equal(raw.includes('secret'), false);
  assert.equal(raw.includes('demuxx'), false);
});
