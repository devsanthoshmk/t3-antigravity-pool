import contextlib
import io
import json
import os
from pathlib import Path
import sqlite3
import subprocess
import sys
import tempfile
import time
import unittest

sys.path.insert(0, str(Path(__file__).resolve().parent))
import pool  # noqa: E402


FAKE_AGY_SCRIPT = '''#!/usr/bin/env python3
import json
import os
import sys
import time
from pathlib import Path

args = sys.argv[1:]
if args == ['usage', '--json']:
    if os.environ.get('REQUIRE_SSH_CONN') == '1' and not os.environ.get('SSH_CONNECTION'):
        print(json.dumps({
            'status': 'SUCCESS',
            'command': {'name': 'usage', 'data': {'groups': [{'name': 'Gemini Models', 'buckets': [
                {'window': '5h', 'remaining_fraction': 1.0, 'reset_time': '2099-01-01T00:00:00Z'},
                {'window': 'weekly', 'remaining_fraction': 1.0, 'reset_time': '2099-01-02T00:00:00Z'},
            ]}]}},
        }))
        sys.exit(0)
    home = Path(os.environ['HOME'])
    tok = home / '.gemini/antigravity-cli/antigravity-oauth-token'
    data = json.loads(tok.read_text())
    email = data.get('id_token_email', '')
    mode_file = Path(os.environ['FAKE_MODES'])
    modes = json.loads(mode_file.read_text()) if mode_file.exists() else {}
    m = modes.get(email, {'5h': 0.8, 'weekly': 0.9})
    probe_log = os.environ.get('FAKE_PROBE_LOG')
    if probe_log:
        with open(probe_log, 'a', encoding='utf-8') as fh:
            fh.write(email + '\\n')
    if m.get('sleep'):
        time.sleep(m['sleep'])
    if m.get('whitespace_err'):
        sys.stderr.write('   \\n  \\n')
        sys.exit(1)
    if m.get('bad_json'):
        print('not json{')
        sys.exit(0)
    if m.get('bad_shape'):
        print(json.dumps(['unexpected']))
        sys.exit(0)
    if m.get('missing_weekly'):
        print(json.dumps({
            'status': 'SUCCESS',
            'command': {'name': 'usage', 'data': {'groups': [{'name': 'Gemini', 'buckets': [
                {'window': '5h', 'remaining_fraction': m['5h'], 'reset_time': '2099-01-01T00:00:00Z'}
            ]}]}},
        }))
        sys.exit(0)
    if m.get('fail'):
        sys.stderr.write('usage error\\n')
        sys.exit(1)
    print(json.dumps({
        'status': 'SUCCESS',
        'command': {
            'name': 'usage',
            'data': {
                'groups': [{
                    'name': 'Gemini Models',
                    'buckets': [
                        {'window': '5h', 'remaining_fraction': m['5h'], 'reset_time': '2099-01-01T00:00:00Z'},
                        {'window': 'weekly', 'remaining_fraction': m['weekly'], 'reset_time': '2099-01-02T00:00:00Z'},
                    ],
                }],
            },
        },
    }))
    sys.exit(0)

if args and args[0] == '-p':
    home = Path(os.environ['HOME'])
    tok = home / '.gemini/antigravity-cli/antigravity-oauth-token'
    data = json.loads(tok.read_text())
    email = data.get('id_token_email', '')
    mode_file = Path(os.environ['FAKE_MODES'])
    modes = json.loads(mode_file.read_text()) if mode_file.exists() else {}
    m = modes.get(email, {'5h': 0.8, 'weekly': 0.9})
    prompt_log = os.environ.get('FAKE_PROMPT_LOG')
    if prompt_log:
        with open(prompt_log, 'a', encoding='utf-8') as fh:
            fh.write(email + '\\n')
    if m.get('tos_banned'):
        msg = 'This service has been disabled in this account for violation of Terms of Service. Please submit an appeal to continue using this product.\\n\\nSubmit Appeal: https://antigravity.google.com/appeal'
        print(json.dumps({'status': 'ERROR', 'response': '', 'error': msg, 'finished_reason': 'error'}))
        sys.stderr.write(f'error: {msg}\\nAGY_ERROR: {{"short_error":"PERMISSION_DENIED (code 403): {msg}","status":"PERMISSION_DENIED","error_code":403}}\\n')
        sys.exit(3)
    if m.get('verify_required'):
        msg = 'VALIDATION_REQUIRED: Please verify your account at https://accounts.google.com/signin/continue via cloudcode-pa.googleapis.com'
        print(json.dumps({'status': 'ERROR', 'response': '', 'error': msg, 'finished_reason': 'error'}))
        sys.stderr.write(f'error: {msg}\\n')
        sys.exit(3)
    if m.get('prompt_fail'):
        print(json.dumps({'status': 'ERROR', 'response': '', 'error': 'temporary upstream error', 'finished_reason': 'error'}))
        sys.exit(1)
    print(json.dumps({'status': 'SUCCESS', 'response': 'Hi!', 'duration_seconds': 0.1, 'num_turns': 1}))
    sys.exit(0)

if args and args[0] == 'acp' and '--login' in args and os.environ.get('FAKE_LOGIN_SIMULATE') == '1':
    gdir = Path(args[args.index('--gemini-dir') + 1])
    if os.environ.get('FAKE_LOGIN_NO_TOKEN') == '1':
        sys.exit(0)
    if os.environ.get('DBUS_SESSION_BUS_ADDRESS') or not os.environ.get('SSH_CONNECTION'):
        sys.exit(0)  # Simulate keyring hijack when DBUS is present or SSH_CONNECTION missing
    app = gdir / 'antigravity-acp'
    app.mkdir(parents=True, exist_ok=True)
    (app / 'antigravity-oauth-token').write_text(json.dumps({
        'token': {'access_token': 'a', 'token_type': 'Bearer', 'refresh_token': 'r-new', 'expiry': '2099-01-01T00:00:00Z', 'expires_in': 3600},
        'auth_method': 'consumer',
        'id_token_email': 'newuser@example.com',
    }))
    sys.exit(0)

if args and args[0] == 'acp' and '--login' not in args and '--help' not in args:
    # Stateful fake ACP child supporting split-line probes, agent->client RPCs, outliving tools, and large frames.
    for raw in sys.stdin:
        line = raw.strip()
        if not line:
            continue
        msg = json.loads(line)
        mid = msg.get('id')
        method = msg.get('method')
        if method == 'initialize':
            sys.stdout.write(json.dumps({'jsonrpc': '2.0', 'id': mid, 'result': {'protocolVersion': 1, 'agentCapabilities': {'loadSession': True}}}) + '\\n')
            sys.stdout.flush()
        elif method == 'session/new':
            sys.stdout.write(json.dumps({'jsonrpc': '2.0', 'id': mid, 'result': {'sessionId': 'sess-1'}}) + '\\n')
            sys.stdout.flush()
        elif method == 'session/prompt':
            p_text = ''
            for part in msg.get('params', {}).get('prompt', []):
                if isinstance(part, dict):
                    p_text += part.get('text', '')
            if 'AGENT_RPC' in p_text:
                # Send agent->client request with SAME numeric id=1 as client might use.
                sys.stdout.write(json.dumps({'jsonrpc': '2.0', 'id': 1, 'method': 'session/request_permission', 'params': {'tool': 'bash'}}) + '\\n')
                sys.stdout.flush()
                # Wait for client response to id=1
                for resp_raw in sys.stdin:
                    resp = json.loads(resp_raw)
                    if resp.get('id') == 1 and 'result' in resp:
                        break
            if 'OUTLIVE_TOOL' in p_text:
                sys.stdout.write(json.dumps({'jsonrpc': '2.0', 'method': 'session/update', 'params': {'sessionId': 'sess-1', 'update': {'sessionUpdate': 'tool_call', 'toolCallId': 'tc-99', 'status': 'in_progress'}}}) + '\\n')
                sys.stdout.flush()
            if 'FINISH_TOOL' in p_text:
                sys.stdout.write(json.dumps({'jsonrpc': '2.0', 'method': 'session/update', 'params': {'sessionId': 'sess-1', 'update': {'sessionUpdate': 'tool_call_update', 'toolCallId': 'tc-99', 'status': 'completed'}}}) + '\\n')
                sys.stdout.flush()
            if 'DROP_BELOW_10' in p_text:
                mode_file = Path(os.environ['FAKE_MODES'])
                modes = json.loads(mode_file.read_text()) if mode_file.exists() else {}
                modes['one@example.com'] = {'5h': 0.08, 'weekly': 0.80}
                mode_file.write_text(json.dumps(modes))
            if 'CONV_DB_TOS' in p_text:
                conv_dir = Path(os.environ['GEMINI_HOME']) / 'antigravity-acp' / 'conversations'
                conv_dir.mkdir(parents=True, exist_ok=True)
                import sqlite3 as _sq
                with _sq.connect(conv_dir / 'sess-1.db') as _db:
                    _db.execute('CREATE TABLE IF NOT EXISTS steps (idx INTEGER PRIMARY KEY, step_type INTEGER, step_payload BLOB, error_details BLOB)')
                    _db.execute('CREATE TABLE IF NOT EXISTS gen_metadata (idx INTEGER PRIMARY KEY, data BLOB)')
                    err_msg = 'transport error (PermissionDenied, HTTP 403): upstream (code 403): This service has been disabled in this account for violation of Terms of Service. Please submit an appeal.'
                    _db.execute('INSERT INTO steps (step_type, step_payload, error_details) VALUES (17, ?, NULL)', (err_msg.encode(),))
                    _db.execute('INSERT INTO gen_metadata (data) VALUES (?)', (err_msg.encode(),))
            if 'CHAT_QUOTES_TOS' in p_text:
                conv_dir = Path(os.environ['GEMINI_HOME']) / 'antigravity-acp' / 'conversations'
                conv_dir.mkdir(parents=True, exist_ok=True)
                import sqlite3 as _sq
                quote = 'User asked about: This service has been disabled in this account for violation of Terms of Service (antigravity.google/appeal).'
                with _sq.connect(conv_dir / 'sess-1.db') as _db:
                    _db.execute('CREATE TABLE IF NOT EXISTS steps (idx INTEGER PRIMARY KEY, step_type INTEGER, step_payload BLOB, error_details BLOB)')
                    _db.execute('CREATE TABLE IF NOT EXISTS gen_metadata (idx INTEGER PRIMARY KEY, data BLOB)')
                    _db.execute('INSERT INTO steps (step_type, step_payload, error_details) VALUES (15, ?, NULL)', (quote.encode(),))
                    _db.execute('INSERT INTO gen_metadata (data) VALUES (?)', (quote.encode(),))
                sys.stdout.write(json.dumps({'jsonrpc': '2.0', 'method': 'session/update', 'params': {'sessionId': 'sess-1', 'update': {'sessionUpdate': 'agent_message_chunk', 'content': {'type': 'text', 'text': quote}}}}) + '\\n')
                sys.stdout.flush()
            if 'BIG_OUTPUT' in p_text:
                big = 'X' * (512 * 1024)
                sys.stdout.write(json.dumps({'jsonrpc': '2.0', 'method': 'session/update', 'params': {'sessionId': 'sess-1', 'update': {'sessionUpdate': 'agent_message_chunk', 'content': {'type': 'text', 'text': big}}}}) + '\\n')
                sys.stdout.flush()
            stop = 'refusal' if 'REFUSAL' in p_text else 'end_turn'
            # Emit split lines to verify partial-line framing.
            out = json.dumps({'jsonrpc': '2.0', 'id': mid, 'result': {'stopReason': stop}}) + '\\n'
            half = len(out) // 2
            sys.stdout.write(out[:half])
            sys.stdout.flush()
            time.sleep(0.02)
            sys.stdout.write(out[half:])
            sys.stdout.flush()
        elif method == 'test/hold':
            time.sleep(10)
    sys.exit(0)

print(json.dumps({'args': args, 'gemini_home': os.environ.get('GEMINI_HOME')}))
'''


class OptionBTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.root = Path(self.tmp.name) / 'pool'
        self.root.mkdir(mode=0o700)
        self.fake_agy = Path(self.tmp.name) / 'fake_agy'
        self.fake_agy.write_text(FAKE_AGY_SCRIPT, encoding='utf-8')
        self.fake_agy.chmod(0o700)
        self.modes_file = Path(self.tmp.name) / 'fake_modes.json'
        os.environ['FAKE_MODES'] = str(self.modes_file)
        accounts = [
            {'id': 'acc1', 'email': 'one@example.com', 'enabled': True, 'credential': {'refresh_token': 'r1'}},
            {'id': 'acc2', 'email': 'two@example.com', 'enabled': True, 'credential': {'refresh_token': 'r2'}},
            {'id': 'acc3', 'email': 'three@example.com', 'enabled': True, 'credential': {'refresh_token': 'r3'}},
            {'id': 'acc4', 'email': 'four@example.com', 'enabled': False, 'excludedReason': 'restricted', 'credential': {'refresh_token': 'r4'}},
        ]
        pool.save_accounts(accounts, self.root)

    def tearDown(self):
        os.environ.pop('FAKE_MODES', None)
        self.tmp.cleanup()

    def set_modes(self, modes: dict):
        self.modes_file.write_text(json.dumps(modes), encoding='utf-8')

    def run_shim(self, args: list[str], route_only: bool = False, extra_env: dict | None = None) -> subprocess.CompletedProcess:
        env = dict(os.environ, AGY_POOL_ROOT=str(self.root), AGY_BIN=str(self.fake_agy), FAKE_MODES=str(self.modes_file))
        if route_only:
            env['AGY_POOL_MODE'] = 'route'
        else:
            env.pop('AGY_POOL_MODE', None)
        if extra_env:
            env.update(extra_env)
        return subprocess.run([sys.executable, str(Path(pool.__file__).resolve()), *args], env=env, capture_output=True, text=True, timeout=20)

    def test_10_percent_reserve_and_missing_window_rules(self):
        # Exactly 0.10 neither triggers retirement nor qualifies as healthy replacement (> 0.10 required).
        state = pool.PoolState(self.root, self.fake_agy)
        now = time.time()
        info_exact = {'last_ok_at': now, 'last_error': '', 'five_hour': 0.10, 'weekly': 0.80}
        self.assertFalse(state.is_account_below_reserve(info_exact, now))
        self.assertEqual(state.replacement_quota(state.accounts[1], info_exact, 0.0, now), 0.10)

        # Missing weekly must not qualify as a replacement.
        self.set_modes({
            'one@example.com': {'5h': 0.05, 'weekly': 0.90},
            'two@example.com': {'5h': 0.90, 'missing_weekly': True},
            'three@example.com': {'5h': 0.70, 'weekly': 0.80},
        })
        state.set_active(state.accounts[0])
        chosen = state.select_account(refresh_usage=True)
        self.assertEqual(chosen['id'], 'acc3')

    def test_full_check_prefers_better_account_when_both_are_below_reserve(self):
        state = pool.PoolState(self.root, self.fake_agy)
        state.set_active(state.accounts[2])
        self.set_modes({
            'one@example.com': {'fail': True},
            'two@example.com': {'5h': 1.0, 'weekly': 0.099},
            'three@example.com': {'5h': 0.49, 'weekly': 0.065},
        })
        result = self.run_shim(['check'])
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertEqual(state.active_id(), 'acc2')
        self.assertEqual(self.run_shim(['check']).returncode, 0)
        self.assertEqual(state.active_id(), 'acc2')

    def test_parallel_probe_slow_account_does_not_starve_healthy_third_account(self):
        self.set_modes({
            'one@example.com': {'sleep': 5.0, '5h': 0.5, 'weekly': 0.5},
            'two@example.com': {'5h': 0.05, 'weekly': 0.5},
            'three@example.com': {'5h': 0.92, 'weekly': 0.88},
        })
        state = pool.PoolState(self.root, self.fake_agy)
        t0 = time.monotonic()
        results = state.probe_accounts_parallel(state.accounts[:3], total_budget=2.2, per_probe_timeout=1.5)
        elapsed = time.monotonic() - t0
        self.assertLess(elapsed, 3.5)
        self.assertEqual(results['acc1']['last_error'], 'timeout')
        self.assertTrue(results['acc3']['ok'])
        self.assertAlmostEqual(results['acc3']['five_hour'], 0.92)

    def test_legacy_quota_cache_migration_and_error_preservation(self):
        # Simulate legacy quota_cache schema (checked_at, ok, error) with a prior good reading.
        db_path = self.root / 'state.sqlite'
        with sqlite3.connect(db_path) as db:
            db.execute('CREATE TABLE quota_cache (id TEXT PRIMARY KEY, checked_at REAL, five_hour REAL, weekly REAL, reset_5h REAL, reset_weekly REAL, ok INTEGER, error TEXT)')
            db.execute("INSERT INTO quota_cache VALUES ('acc1', ?, 0.65, 0.75, 0, 0, 1, '')", (time.time(),))

        state = pool.PoolState(self.root, self.fake_agy)
        info = state.get_quota('acc1')
        self.assertAlmostEqual(info['five_hour'], 0.65)
        self.assertTrue(info['ok'])

        # Transient failure must preserve prior last_ok_at & five_hour while recording last_error.
        self.set_modes({'one@example.com': {'fail': True}})
        state.probe_usage(state.accounts[0])
        info2 = state.get_quota('acc1')
        self.assertAlmostEqual(info2['five_hour'], 0.65)
        self.assertEqual(info2['last_error'], 'usage-failed')
        self.assertFalse(info2['ok'])

    def test_supervisor_proactive_retirement_and_next_launch_switch(self):
        t3_dir = Path(self.tmp.name) / 't3-live'
        t3_dir.mkdir()
        self.set_modes({
            'one@example.com': {'5h': 0.50, 'weekly': 0.90},
            'two@example.com': {'5h': 0.88, 'weekly': 0.90},
            'three@example.com': {'5h': 0.60, 'weekly': 0.80},
        })
        state = pool.PoolState(self.root, self.fake_agy)
        state.set_active(state.accounts[0])

        env = dict(
            os.environ,
            AGY_POOL_ROOT=str(self.root),
            AGY_BIN=str(self.fake_agy),
            FAKE_MODES=str(self.modes_file),
            AGY_POOL_MODE='route',
            AGY_POOL_AUTO_RETIRE='1',
            AGY_POOL_SETTLE_SECONDS='0.15',
            AGY_POOL_RETIRE_DEBOUNCE='0',
        )
        proc = subprocess.Popen(
            [sys.executable, str(Path(pool.__file__).resolve()), 'acp', '--gemini-dir', str(t3_dir), '--app-data-dir', 'antigravity-acp'],
            env=env, stdin=subprocess.PIPE, stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True,
        )
        try:
            def rpc(i, method, params):
                proc.stdin.write(json.dumps({'jsonrpc': '2.0', 'id': i, 'method': method, 'params': params}) + '\n')
                proc.stdin.flush()
                while True:
                    line = proc.stdout.readline()
                    self.assertTrue(line, 'Unexpected EOF from supervisor')
                    msg = json.loads(line)
                    if msg.get('id') == i:
                        return msg

            self.assertIn('result', rpc(1, 'initialize', {'protocolVersion': 1}))
            self.assertIn('result', rpc(2, 'session/new', {'cwd': str(t3_dir), 'mcpServers': []}))
            # Simulate turn causing acc1 to drop to 8% (< 10% reserve); supervisor should retire cleanly when idle!
            res = rpc(3, 'session/prompt', {'sessionId': 'sess-1', 'prompt': [{'type': 'text', 'text': 'DROP_BELOW_10'}]})
            self.assertEqual(res['result']['stopReason'], 'end_turn')

            rc = proc.wait(timeout=8)
            self.assertEqual(rc, 0)
            # Active preference switched to acc2, and T3 display token synced!
            state2 = pool.PoolState(self.root, self.fake_agy)
            self.assertEqual(state2.active_id(), 'acc2')
            disp_tok = json.loads((t3_dir / 'antigravity-acp/antigravity-oauth-token').read_text())
            self.assertEqual(disp_tok['id_token_email'], 'two@example.com')
        finally:
            for stream in (proc.stdin, proc.stdout, proc.stderr):
                if stream is not None:
                    try:
                        stream.close()
                    except OSError:
                        pass
            if proc.poll() is None:
                proc.kill()
                proc.wait()

    def test_supervisor_holds_for_outliving_tools_matching_ids_and_aborts_on_new_prompt(self):
        t3_dir = Path(self.tmp.name) / 't3-tools'
        t3_dir.mkdir()
        self.set_modes({
            'one@example.com': {'5h': 0.50, 'weekly': 0.90},
            'two@example.com': {'5h': 0.88, 'weekly': 0.90},
            'three@example.com': {'5h': 0.60, 'weekly': 0.80},
        })
        state = pool.PoolState(self.root, self.fake_agy)
        state.set_active(state.accounts[0])

        env = dict(
            os.environ,
            AGY_POOL_ROOT=str(self.root),
            AGY_BIN=str(self.fake_agy),
            FAKE_MODES=str(self.modes_file),
            AGY_POOL_MODE='route',
            AGY_POOL_AUTO_RETIRE='1',
            AGY_POOL_SETTLE_SECONDS='0.2',
            AGY_POOL_RETIRE_DEBOUNCE='0',
        )
        proc = subprocess.Popen(
            [sys.executable, str(Path(pool.__file__).resolve()), 'acp', '--gemini-dir', str(t3_dir), '--app-data-dir', 'antigravity-acp'],
            env=env, stdin=subprocess.PIPE, stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True,
        )
        try:
            def send(obj):
                proc.stdin.write(json.dumps(obj) + '\n')
                proc.stdin.flush()

            def read_until_id(target_id):
                while True:
                    line = proc.stdout.readline()
                    self.assertTrue(line, 'Unexpected EOF')
                    msg = json.loads(line)
                    if msg.get('id') == target_id and ('result' in msg or 'error' in msg):
                        return msg

            send({'jsonrpc': '2.0', 'id': 1, 'method': 'initialize', 'params': {'protocolVersion': 1}})
            read_until_id(1)

            # Prompt 1: triggers agent->client request with matching id=1, drops quota < 10%, starts outliving tool tc-99, and large output!
            send({'jsonrpc': '2.0', 'id': 2, 'method': 'session/prompt', 'params': {'sessionId': 'sess-1', 'prompt': [{'type': 'text', 'text': 'AGENT_RPC DROP_BELOW_10 OUTLIVE_TOOL BIG_OUTPUT'}]}})
            while True:
                line = proc.stdout.readline()
                msg = json.loads(line)
                if msg.get('method') == 'session/request_permission' and msg.get('id') == 1:
                    # Reply to agent's id=1 request
                    send({'jsonrpc': '2.0', 'id': 1, 'result': {'granted': True}})
                elif msg.get('id') == 2 and 'result' in msg:
                    break

            # Even though acc1 is below 10%, supervisor MUST NOT retire while tc-99 is in_progress!
            time.sleep(0.6)
            self.assertIsNone(proc.poll())

            # Prompt 2 finishes tc-99 -> now supervisor can retire cleanly!
            send({'jsonrpc': '2.0', 'id': 3, 'method': 'session/prompt', 'params': {'sessionId': 'sess-1', 'prompt': [{'type': 'text', 'text': 'FINISH_TOOL'}]}})
            read_until_id(3)
            rc = proc.wait(timeout=8)
            self.assertEqual(rc, 0)
        finally:
            for stream in (proc.stdin, proc.stdout, proc.stderr):
                if stream is not None:
                    try:
                        stream.close()
                    except OSError:
                        pass
            if proc.poll() is None:
                proc.kill()
                proc.wait()

    def test_supervisor_aborts_retirement_when_new_prompt_arrives_during_settle(self):
        t3_dir = Path(self.tmp.name) / 't3-abort'
        t3_dir.mkdir()
        self.set_modes({
            'one@example.com': {'5h': 0.50, 'weekly': 0.90},
            'two@example.com': {'5h': 0.88, 'weekly': 0.90},
        })
        state = pool.PoolState(self.root, self.fake_agy)
        state.set_active(state.accounts[0])

        env = dict(
            os.environ,
            AGY_POOL_ROOT=str(self.root),
            AGY_BIN=str(self.fake_agy),
            FAKE_MODES=str(self.modes_file),
            AGY_POOL_MODE='route',
            AGY_POOL_AUTO_RETIRE='1',
            AGY_POOL_SETTLE_SECONDS='0.6',
            AGY_POOL_RETIRE_DEBOUNCE='0',
        )
        proc = subprocess.Popen(
            [sys.executable, str(Path(pool.__file__).resolve()), 'acp', '--gemini-dir', str(t3_dir), '--app-data-dir', 'antigravity-acp'],
            env=env, stdin=subprocess.PIPE, stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True,
        )
        try:
            def rpc(i, method, params):
                proc.stdin.write(json.dumps({'jsonrpc': '2.0', 'id': i, 'method': method, 'params': params}) + '\n')
                proc.stdin.flush()
                while True:
                    line = proc.stdout.readline()
                    self.assertTrue(line, 'Unexpected EOF')
                    msg = json.loads(line)
                    if msg.get('id') == i:
                        return msg

            rpc(1, 'initialize', {'protocolVersion': 1})
            rpc(2, 'session/prompt', {'sessionId': 'sess-1', 'prompt': [{'type': 'text', 'text': 'DROP_BELOW_10'}]})
            # Send next prompt before 0.6s settle expires -> supervisor must abort retirement and serve it!
            time.sleep(0.2)
            res3 = rpc(3, 'session/prompt', {'sessionId': 'sess-1', 'prompt': [{'type': 'text', 'text': 'KEEP_GOING'}]})
            self.assertEqual(res3['result']['stopReason'], 'end_turn')
            # Now stay quiet past settle window -> supervisor retires cleanly.
            self.assertEqual(proc.wait(timeout=8), 0)
        finally:
            for stream in (proc.stdin, proc.stdout, proc.stderr):
                if stream is not None:
                    try:
                        stream.close()
                    except OSError:
                        pass
            if proc.poll() is None:
                proc.kill()
                proc.wait()

    def test_t3_binding_conflict_and_path_safety(self):
        t3_one = Path(self.tmp.name) / 't3-one'
        t3_two = Path(self.tmp.name) / 't3-two'
        t3_one.mkdir()
        t3_two.mkdir()
        (t3_one / 'AGENTS.md').write_text('# Agents', encoding='utf-8')
        state = pool.PoolState(self.root, self.fake_agy)
        prof = pool.profile_dir_for('acc1', self.root)
        pool.ensure_profile_token(state.accounts[0], 'antigravity-acp', self.root)
        pool.link_shared_t3_dirs(prof, t3_one, 'antigravity-acp')
        self.assertTrue((prof / 'AGENTS.md').is_symlink())
        self.assertFalse((t3_one / 'antigravity-acp/brain').is_symlink())
        with self.assertRaises(SystemExit):
            pool.link_shared_t3_dirs(prof, t3_two, 'antigravity-acp')
        with self.assertRaises(ValueError):
            pool.validate_account_id('../escape')
        with self.assertRaises(ValueError):
            pool.parse_acp_dir_args(['acp', '--app-data-dir', 'a/b'])

    def test_cli_help_and_unknown_command(self):
        for args in ([], ['help'], ['--help'], ['-h'], ['remove', '--help']):
            res = self.run_shim(args, route_only=False)
            self.assertEqual(res.returncode, 0, res.stderr)
            self.assertIn('Usage: agy-pool', res.stdout)
            self.assertIn('remove <index|email|id>', res.stdout)

        bad = self.run_shim(['bogus-cmd'], route_only=False)
        self.assertEqual(bad.returncode, 2)
        self.assertIn('Unknown command: bogus-cmd', bad.stderr)
        self.assertIn('Usage: agy-pool', bad.stderr)

        # Route mode must still forward --help to real agy, not pool help.
        res_route_help = self.run_shim(['--help'], route_only=True)
        self.assertEqual(json.loads(res_route_help.stdout)['args'], ['--help'])

    def test_cli_remove_by_index_email_multiple_and_all_preserves_t3_data(self):
        t3_dir = Path(self.tmp.name) / 't3-keep'
        t3_dir.mkdir()
        state = pool.PoolState(self.root, self.fake_agy)
        state.set_active(state.accounts[0])
        prof1 = pool.profile_dir_for('acc1', self.root)
        pool.ensure_profile_token(state.accounts[0], 'antigravity-acp', self.root)
        pool.link_shared_t3_dirs(prof1, t3_dir, 'antigravity-acp')
        # Put a real T3 conversation file in shared brain & conversations; remove must NEVER delete it.
        conv_file = t3_dir / 'antigravity-acp/conversations/keep-me.db'
        conv_file.write_text('important-chat', encoding='utf-8')
        brain_file = t3_dir / 'antigravity-acp/brain/note.md'
        brain_file.write_text('important-note', encoding='utf-8')
        state.save_quota_result('acc1', {'last_ok_at': time.time(), 'last_attempt_at': time.time(), 'five_hour': 0.5, 'weekly': 0.5, 'ok': True, 'last_error': ''})
        state.set_cooldown('acc1', time.time() + 600, 'quota-exhausted')

        # Remove active acc1 (index 1) and restricted acc4 (email) together.
        res = self.run_shim(['remove', '1', 'four@example.com'])
        self.assertEqual(res.returncode, 0, res.stderr)
        self.assertIn('Removed one@example.com.', res.stdout)
        self.assertIn('Removed four@example.com.', res.stdout)
        self.assertIn('Active Antigravity account switched to two@example.com.', res.stdout)

        # Verify shared T3 files are completely intact, while acc1 profile/cache/cooldown are removed.
        self.assertEqual(conv_file.read_text(encoding='utf-8'), 'important-chat')
        self.assertEqual(brain_file.read_text(encoding='utf-8'), 'important-note')
        self.assertFalse(prof1.exists())
        state2 = pool.PoolState(self.root, self.fake_agy)
        self.assertEqual([a['id'] for a in state2.accounts], ['acc2', 'acc3'])
        self.assertEqual(state2.active_id(), 'acc2')
        self.assertIsNone(state2.get_quota('acc1'))
        with state2.db() as db:
            self.assertIsNone(db.execute("SELECT 1 FROM accounts WHERE id='acc1'").fetchone())

        # Missing selector returns non-zero cleanly while accounts exist.
        res_missing = self.run_shim(['remove', 'nonexistent@example.com'])
        self.assertNotEqual(res_missing.returncode, 0)
        self.assertIn('Account not found', res_missing.stderr)

        # Remove remaining via `rm --all`.
        res_all = self.run_shim(['rm', '--all'])
        self.assertEqual(res_all.returncode, 0, res_all.stderr)
        self.assertIn('No eligible active account remaining', res_all.stdout)
        state3 = pool.PoolState(self.root, self.fake_agy)
        self.assertEqual(state3.accounts, [])
        self.assertIsNone(state3.active_id())

        res_empty = self.run_shim(['remove', '1'])
        self.assertNotEqual(res_empty.returncode, 0)
        self.assertIn('No accounts enrolled', res_empty.stderr)

    def test_usage_probe_sets_ssh_connection_when_unset(self):
        self.set_modes({'one@example.com': {'5h': 0.25, 'weekly': 0.40}})
        env = dict(
            os.environ,
            AGY_POOL_ROOT=str(self.root),
            AGY_BIN=str(self.fake_agy),
            FAKE_MODES=str(self.modes_file),
            REQUIRE_SSH_CONN='1',
        )
        env.pop('SSH_CONNECTION', None)
        env.pop('AGY_POOL_MODE', None)
        res = subprocess.run(
            [sys.executable, str(Path(pool.__file__).resolve()), 'status'],
            env=env, capture_output=True, text=True, timeout=20,
        )
        self.assertEqual(res.returncode, 0, res.stderr)
        self.assertIn('one@example.com: eligible [5h: 25.0%, weekly: 40.0%]', res.stdout)

    def test_cmd_add_forces_file_storage_env_and_errors_if_token_missing(self):
        self.set_modes({'newuser@example.com': {'5h': 0.85, 'weekly': 0.90}})
        env = dict(
            os.environ,
            AGY_POOL_ROOT=str(self.root),
            AGY_BIN=str(self.fake_agy),
            FAKE_MODES=str(self.modes_file),
            FAKE_LOGIN_SIMULATE='1',
            DBUS_SESSION_BUS_ADDRESS='unix:path=/tmp/fake-dbus',
        )
        env.pop('SSH_CONNECTION', None)
        env.pop('AGY_POOL_MODE', None)

        res = subprocess.run(
            [sys.executable, str(Path(pool.__file__).resolve()), 'add'],
            env=env, capture_output=True, text=True, timeout=20,
        )
        self.assertEqual(res.returncode, 0, res.stderr)
        self.assertIn('Enrolled newuser@example.com', res.stdout)
        state = pool.PoolState(self.root, self.fake_agy)
        self.assertIn('newuser@example.com', [a.get('email') for a in state.accounts])

        # Missing token file after rc=0 must print an explicit error instead of exiting silently.
        env_no_tok = dict(env, FAKE_LOGIN_NO_TOKEN='1')
        res_err = subprocess.run(
            [sys.executable, str(Path(pool.__file__).resolve()), 'add'],
            env=env_no_tok, capture_output=True, text=True, timeout=20,
        )
        self.assertNotEqual(res_err.returncode, 0)
        self.assertIn('no file-stored OAuth token was written', res_err.stderr)

    def test_retirement_probe_gives_replacements_full_budget_when_stale(self):
        t3_dir = Path(self.tmp.name) / 't3-budget'
        t3_dir.mkdir()
        self.set_modes({
            'one@example.com': {'5h': 0.50, 'weekly': 0.90, 'sleep': 0.6},
            'two@example.com': {'5h': 0.85, 'weekly': 0.90, 'sleep': 0.6},
        })
        state = pool.PoolState(self.root, self.fake_agy)
        state.set_active(state.accounts[0])

        # Tight 1.0s budget: cur_acct takes 0.6s and stale replacement also takes 0.6s (1.2s total).
        # Replacement must get its own full 1.0s budget instead of failing with 0.4s leftover!
        env = dict(
            os.environ,
            AGY_POOL_ROOT=str(self.root),
            AGY_BIN=str(self.fake_agy),
            FAKE_MODES=str(self.modes_file),
            AGY_POOL_MODE='route',
            AGY_POOL_AUTO_RETIRE='1',
            AGY_POOL_SETTLE_SECONDS='0.1',
            AGY_POOL_RETIRE_DEBOUNCE='0',
            AGY_POOL_LAUNCH_BUDGET='1.0',
            AGY_POOL_LAUNCH_PROBE_TIMEOUT='1.0',
        )
        proc = subprocess.Popen(
            [sys.executable, str(Path(pool.__file__).resolve()), 'acp', '--gemini-dir', str(t3_dir), '--app-data-dir', 'antigravity-acp'],
            env=env, stdin=subprocess.PIPE, stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True,
        )
        try:
            def rpc(i, method, params):
                proc.stdin.write(json.dumps({'jsonrpc': '2.0', 'id': i, 'method': method, 'params': params}) + '\n')
                proc.stdin.flush()
                while True:
                    line = proc.stdout.readline()
                    self.assertTrue(line, 'Unexpected EOF')
                    msg = json.loads(line)
                    if msg.get('id') == i:
                        return msg

            rpc(1, 'initialize', {'protocolVersion': 1})
            # Expire replacement caches so retirement probe must invoke fake_agy for acc2 under tight budget!
            with state.db() as db:
                db.execute("UPDATE quota_cache SET last_ok_at = 0 WHERE id IN ('acc2', 'acc3')")
            rpc(2, 'session/prompt', {'sessionId': 'sess-1', 'prompt': [{'type': 'text', 'text': 'DROP_BELOW_10'}]})
            self.assertEqual(proc.wait(timeout=8), 0)
            self.assertEqual(pool.PoolState(self.root, self.fake_agy).active_id(), 'acc2')
        finally:
            for stream in (proc.stdin, proc.stdout, proc.stderr):
                if stream is not None:
                    try:
                        stream.close()
                    except OSError:
                        pass
            if proc.poll() is None:
                proc.kill()
                proc.wait()

    def test_launch_probes_again_even_with_recent_good_quota(self):
        t3_dir = Path(self.tmp.name) / 't3-fast'
        t3_dir.mkdir()
        # The old healthy reading must not mask freshly exhausted quota.
        self.set_modes({
            'one@example.com': {'5h': 0.0, 'weekly': 0.80},
            'two@example.com': {'5h': 0.85, 'weekly': 0.90},
        })
        state = pool.PoolState(self.root, self.fake_agy)
        state.set_active(state.accounts[0])
        old_ts = time.time() - 5
        for acct in state.accounts[:2]:
            state.save_quota_result(acct['id'], {
                'last_ok_at': old_ts, 'last_attempt_at': old_ts,
                'five_hour': 0.65, 'weekly': 0.80, 'reset_5h': 0.0, 'reset_weekly': 0.0,
                'groups_json': '[]', 'ok': True, 'last_error': '',
            })

        env = dict(
            os.environ,
            AGY_POOL_ROOT=str(self.root),
            AGY_BIN=str(self.fake_agy),
            FAKE_MODES=str(self.modes_file),
            AGY_POOL_MODE='route',
            AGY_POOL_AUTO_RETIRE='1',
        )
        proc = subprocess.Popen(
            [sys.executable, str(Path(pool.__file__).resolve()), 'acp', '--gemini-dir', str(t3_dir), '--app-data-dir', 'antigravity-acp'],
            env=env, stdin=subprocess.PIPE, stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True,
        )
        try:
            proc.stdin.write(json.dumps({'jsonrpc': '2.0', 'id': 1, 'method': 'initialize', 'params': {'protocolVersion': 1}}) + '\n')
            proc.stdin.flush()
            line = proc.stdout.readline()
            self.assertIn('result', json.loads(line))
            self.assertEqual(state.active_id(), 'acc2')
        finally:
            for stream in (proc.stdin, proc.stdout, proc.stderr):
                if stream is not None:
                    try:
                        stream.close()
                    except OSError:
                        pass
            if proc.poll() is None:
                proc.kill()
                proc.wait()

    def test_route_mode_and_self_recursion_guard(self):
        # route_only must pass `acp --login` and `status` untouched to agy.
        res_login = self.run_shim(['acp', '--login', '--gemini-dir', '/tmp/x'], route_only=True)
        self.assertEqual(json.loads(res_login.stdout)['args'], ['acp', '--login', '--gemini-dir', '/tmp/x'])
        res_status = self.run_shim(['status'], route_only=True)
        self.assertEqual(json.loads(res_status.stdout)['args'], ['status'])

        # Admin shim (`agy-pool`) must override inherited AGY_POOL_MODE=route.
        env_admin_override = dict(
            os.environ,
            AGY_POOL_ROOT=str(self.root),
            AGY_BIN=str(self.fake_agy),
            FAKE_MODES=str(self.modes_file),
            AGY_POOL_MODE='route',
        )
        agy_pool_shim = Path(__file__).resolve().with_name('agy-pool')
        (self.root / 'pool.py').write_text(Path(pool.__file__).read_text(encoding='utf-8'), encoding='utf-8')
        res_shim = subprocess.run([str(agy_pool_shim), 'status', '--cached'], env=env_admin_override, capture_output=True, text=True, timeout=15)
        self.assertEqual(res_shim.returncode, 0, res_shim.stderr)
        self.assertIn('one@example.com', res_shim.stdout)

        with self.assertRaises(SystemExit):
            pool.resolve_agy_bin(Path(pool.__file__))

    def test_transient_probe_grace_and_manual_use_stickiness(self):
        t3_dir = Path(self.tmp.name) / 't3-sticky'
        t3_dir.mkdir()
        pool.link_shared_t3_dirs(pool.profile_dir_for('acc1', self.root), t3_dir, 'antigravity-acp')
        pool.link_shared_t3_dirs(pool.profile_dir_for('acc2', self.root), t3_dir, 'antigravity-acp')

        now = time.time()
        state = pool.PoolState(self.root, self.fake_agy)
        state.set_active(state.accounts[0])
        state.save_quota_result('acc1', {'last_ok_at': now - 60, 'last_attempt_at': now - 60, 'five_hour': 0.80, 'weekly': 0.90, 'ok': True, 'last_error': ''})
        state.save_quota_result('acc2', {'last_ok_at': now - 30, 'last_attempt_at': now - 30, 'five_hour': 1.0, 'weekly': 1.0, 'ok': True, 'last_error': ''})
        state.save_quota_result('acc3', {'last_ok_at': now - 30, 'last_attempt_at': now - 30, 'five_hour': 0.95, 'weekly': 1.0, 'ok': True, 'last_error': ''})

        # Single transient failure on active account MUST NOT cause flip to higher-quota sibling.
        state.save_quota_result('acc1', {'last_attempt_at': now - 5, 'ok': False, 'last_error': 'timeout'})
        self.assertEqual(state.get_quota('acc1')['consecutive_errors'], 1)
        chosen = state.select_account(refresh_usage=False)
        self.assertEqual(chosen['id'], 'acc1')

        # Second consecutive failure exhausts single-failure grace and allows failover.
        state.save_quota_result('acc1', {'last_attempt_at': now - 2, 'ok': False, 'last_error': 'timeout'})
        self.assertEqual(state.get_quota('acc1')['consecutive_errors'], 2)
        chosen2 = state.select_account(refresh_usage=False)
        self.assertEqual(chosen2['id'], 'acc2')

        # Explicit `agy-pool use 1` resets consecutive_errors (preserving last_error history), syncs T3 token,
        # bumps selection_revision, and stays sticky even if acc1's quota reading is older than routing cache cutoff.
        with state.db() as db:
            db.execute("UPDATE quota_cache SET last_ok_at = ? WHERE id = 'acc1'", (now - 7200,))
        rev_before = state.selection_revision()
        with contextlib.redirect_stdout(io.StringIO()):
            pool.cmd_use(self.root, self.fake_agy, '1')
        state2 = pool.PoolState(self.root, self.fake_agy)
        self.assertGreater(state2.selection_revision(), rev_before)
        self.assertEqual(state2.active_id(), 'acc1')
        q1 = state2.get_quota('acc1')
        self.assertEqual(q1['consecutive_errors'], 0)
        self.assertEqual(q1['last_error'], 'timeout')
        t3_tok = json.loads((t3_dir / 'antigravity-acp/antigravity-oauth-token').read_text(encoding='utf-8'))
        self.assertEqual(t3_tok['id_token_email'], 'one@example.com')
        self.assertEqual(state2.select_account(refresh_usage=False)['id'], 'acc1')

        # Excluded account cannot be forced via `use`.
        with self.assertRaises(SystemExit):
            pool.cmd_use(self.root, self.fake_agy, '4')

    def test_supervisor_quarantines_tos_disabled_and_epoch_fences_enable(self):
        t3_dir = Path(self.tmp.name) / 't3-tos'
        t3_dir.mkdir()
        # Disable acc2 and acc3 so acc1 is the ONLY enabled account (verifies quarantine works with 0 replacements).
        accounts = pool.load_accounts(self.root)
        for a in accounts:
            if a['id'] in ('acc2', 'acc3'):
                a['enabled'] = False
        pool.save_accounts(accounts, self.root)

        state = pool.PoolState(self.root, self.fake_agy)
        state.set_active(state.accounts[0])
        now = time.time()
        state.save_quota_result('acc1', {'last_ok_at': now, 'last_attempt_at': now, 'five_hour': 1.0, 'weekly': 1.0, 'ok': True, 'last_error': ''})

        env = dict(
            os.environ,
            AGY_POOL_ROOT=str(self.root),
            AGY_BIN=str(self.fake_agy),
            FAKE_MODES=str(self.modes_file),
            AGY_POOL_MODE='route',
            AGY_POOL_AUTO_RETIRE='1',
            AGY_POOL_SETTLE_SECONDS='0.1',
            AGY_POOL_RETIRE_DEBOUNCE='300',
        )
        proc = subprocess.Popen(
            [sys.executable, str(Path(pool.__file__).resolve()), 'acp', '--gemini-dir', str(t3_dir), '--app-data-dir', 'antigravity-acp'],
            env=env, stdin=subprocess.PIPE, stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True,
        )
        try:
            def rpc(i, method, params):
                proc.stdin.write(json.dumps({'jsonrpc': '2.0', 'id': i, 'method': method, 'params': params}) + '\n')
                proc.stdin.flush()
                while True:
                    line = proc.stdout.readline()
                    self.assertTrue(line, 'Unexpected EOF')
                    msg = json.loads(line)
                    if msg.get('id') == i:
                        return msg

            rpc(1, 'initialize', {'protocolVersion': 1})
            rpc(2, 'session/new', {})
            rpc(3, 'session/prompt', {'sessionId': 'sess-1', 'prompt': [{'type': 'text', 'text': 'CONV_DB_TOS'}]})
            # Even with RETIRE_DEBOUNCE=300 and NO replacements, provenance check quarantines acc1 and retires cleanly.
            self.assertEqual(proc.wait(timeout=8), 0)
        finally:
            for stream in (proc.stdin, proc.stdout, proc.stderr):
                if stream is not None:
                    try:
                        stream.close()
                    except OSError:
                        pass
            if proc.poll() is None:
                proc.kill()
                proc.wait()

        after = pool.PoolState(self.root, self.fake_agy)
        acc1 = next(a for a in after.accounts if a['id'] == 'acc1')
        self.assertFalse(acc1.get('enabled', True))
        self.assertEqual(acc1.get('excludedReason'), 'upstream-tos-disabled')
        self.assertIsNone(after.active_id())
        self.assertFalse((t3_dir / 'antigravity-acp/antigravity-oauth-token').exists())

        # Re-enabling via `cmd_enable` verifies ban release (`usage` + `hi`), restores eligibility, and bumps epoch.
        with contextlib.redirect_stdout(io.StringIO()):
            rc = pool.cmd_enable(self.root, self.fake_agy, 'acc1')
        self.assertEqual(rc, 0)
        enabled_state = pool.PoolState(self.root, self.fake_agy)
        acc1_en = next(a for a in enabled_state.accounts if a['id'] == 'acc1')
        self.assertTrue(acc1_en['enabled'])
        self.assertNotIn('excludedReason', acc1_en)
        self.assertEqual(acc1_en['epoch'], 1)
        q1 = enabled_state.get_quota('acc1')
        self.assertIsNotNone(q1)
        self.assertAlmostEqual(q1['five_hour'], 0.80)

        # Delayed quarantine from stale epoch=0 MUST be ignored after epoch bump!
        applied, _ = enabled_state.quarantine_account('acc1', 'upstream-tos-disabled', expected_epoch=0)
        self.assertFalse(applied)
        self.assertTrue(pool.PoolState(self.root, self.fake_agy).accounts[0]['enabled'])

    def test_supervisor_ignores_tos_phrase_quoted_in_model_chat_text(self):
        t3_dir = Path(self.tmp.name) / 't3-quote'
        t3_dir.mkdir()
        self.set_modes({'one@example.com': {'5h': 0.80, 'weekly': 0.90}})
        state = pool.PoolState(self.root, self.fake_agy)
        state.set_active(state.accounts[0])

        env = dict(
            os.environ,
            AGY_POOL_ROOT=str(self.root),
            AGY_BIN=str(self.fake_agy),
            FAKE_MODES=str(self.modes_file),
            AGY_POOL_MODE='route',
            AGY_POOL_AUTO_RETIRE='1',
            AGY_POOL_SETTLE_SECONDS='0.1',
            AGY_POOL_RETIRE_DEBOUNCE='300',
        )
        proc = subprocess.Popen(
            [sys.executable, str(Path(pool.__file__).resolve()), 'acp', '--gemini-dir', str(t3_dir), '--app-data-dir', 'antigravity-acp'],
            env=env, stdin=subprocess.PIPE, stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True,
        )
        try:
            def rpc(i, method, params):
                proc.stdin.write(json.dumps({'jsonrpc': '2.0', 'id': i, 'method': method, 'params': params}) + '\n')
                proc.stdin.flush()
                while True:
                    line = proc.stdout.readline()
                    self.assertTrue(line, 'Unexpected EOF')
                    msg = json.loads(line)
                    if msg.get('id') == i:
                        return msg

            rpc(1, 'initialize', {'protocolVersion': 1})
            rpc(2, 'session/new', {})
            rpc(3, 'session/prompt', {'sessionId': 'sess-1', 'prompt': [{'type': 'text', 'text': 'CHAT_QUOTES_TOS'}]})
            time.sleep(0.35)
            self.assertIsNone(proc.poll())  # Must NOT quarantine or retire!
            rpc(4, 'session/prompt', {'sessionId': 'sess-1', 'prompt': [{'type': 'text', 'text': 'followup'}]})
            self.assertTrue(pool.PoolState(self.root, self.fake_agy).accounts[0]['enabled'])
        finally:
            for stream in (proc.stdin, proc.stdout, proc.stderr):
                if stream is not None:
                    try:
                        stream.close()
                    except OSError:
                        pass
            if proc.poll() is None:
                proc.kill()
                proc.wait()

    def test_retirement_probes_all_replacements_and_picks_best(self):
        t3_dir = Path(self.tmp.name) / 't3-seq'
        t3_dir.mkdir()
        probe_log = Path(self.tmp.name) / 'probes.log'
        self.set_modes({
            'one@example.com': {'5h': 0.50, 'weekly': 0.90},
            'two@example.com': {'5h': 0.85, 'weekly': 0.09},
            'three@example.com': {'5h': 0.95, 'weekly': 0.099},
        })
        state = pool.PoolState(self.root, self.fake_agy)
        state.set_active(state.accounts[0])

        env = dict(
            os.environ,
            AGY_POOL_ROOT=str(self.root),
            AGY_BIN=str(self.fake_agy),
            FAKE_MODES=str(self.modes_file),
            FAKE_PROBE_LOG=str(probe_log),
            AGY_POOL_MODE='route',
            AGY_POOL_AUTO_RETIRE='1',
            AGY_POOL_SETTLE_SECONDS='0.1',
            AGY_POOL_RETIRE_DEBOUNCE='0',
        )
        proc = subprocess.Popen(
            [sys.executable, str(Path(pool.__file__).resolve()), 'acp', '--gemini-dir', str(t3_dir), '--app-data-dir', 'antigravity-acp'],
            env=env, stdin=subprocess.PIPE, stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True,
        )
        try:
            def rpc(i, method, params):
                proc.stdin.write(json.dumps({'jsonrpc': '2.0', 'id': i, 'method': method, 'params': params}) + '\n')
                proc.stdin.flush()
                while True:
                    line = proc.stdout.readline()
                    self.assertTrue(line, 'Unexpected EOF')
                    msg = json.loads(line)
                    if msg.get('id') == i:
                        return msg

            rpc(1, 'initialize', {'protocolVersion': 1})
            # Fresh launch readings must not skip replacement probes.
            probe_log.unlink(missing_ok=True)
            rpc(2, 'session/prompt', {'sessionId': 'sess-1', 'prompt': [{'type': 'text', 'text': 'DROP_BELOW_10'}]})
            self.assertEqual(proc.wait(timeout=8), 0)
            self.assertEqual(pool.PoolState(self.root, self.fake_agy).active_id(), 'acc3')
            probed = probe_log.read_text(encoding='utf-8').splitlines() if probe_log.exists() else []
            self.assertIn('two@example.com', probed)
            self.assertIn('three@example.com', probed)
        finally:
            for stream in (proc.stdin, proc.stdout, proc.stderr):
                if stream is not None:
                    try:
                        stream.close()
                    except OSError:
                        pass
            if proc.poll() is None:
                proc.kill()
                proc.wait()

    def test_full_check_switches_exhausted_active_and_clears_selection_when_all_exhausted(self):
        state = pool.PoolState(self.root, self.fake_agy)
        state.set_active(state.accounts[0])
        state.set_manual_pin('acc1')
        t3_dir = Path(self.tmp.name) / 't3-status'
        t3_dir.mkdir()
        profile = pool.profile_dir_for('acc1', self.root)
        pool.ensure_profile_token(state.accounts[0], 'antigravity-acp', self.root)
        pool.link_shared_t3_dirs(profile, t3_dir, 'antigravity-acp')
        pool.sync_t3_display_token(profile, t3_dir, 'antigravity-acp')
        display_token = t3_dir / 'antigravity-acp/antigravity-oauth-token'
        self.set_modes({
            'one@example.com': {'5h': 0.0, 'weekly': 0.08},
            'two@example.com': {'5h': 0.75, 'weekly': 0.28},
            'three@example.com': {'5h': 0.88, 'weekly': 0.73},
        })

        cached = self.run_shim(['check', '--cached'])
        self.assertIn('one@example.com (active)', cached.stdout)
        result = self.run_shim(['check'])
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertIn('one@example.com: cooldown (quota-exhausted', result.stdout)
        self.assertIn('three@example.com (active): eligible', result.stdout)
        self.assertEqual(state.active_id(), 'acc3')
        self.assertIsNone(state.manual_pin_id())
        self.assertEqual(json.loads(display_token.read_text())['id_token_email'], 'three@example.com')

        self.set_modes({
            email: {'5h': 0.0, 'weekly': 0.5}
            for email in ('one@example.com', 'two@example.com', 'three@example.com')
        })
        result = self.run_shim(['status'])
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertIsNone(state.active_id())
        self.assertNotIn('(active)', result.stdout)
        self.assertFalse(display_token.exists())

    def test_verification_cooldown_survives_inconclusive_probe_and_recovery_keeps_quota_cooldown(self):
        state = pool.PoolState(self.root, self.fake_agy)
        state.set_cooldown('acc1', time.time() + 3600, 'verification-required')
        self.set_modes({'one@example.com': {'5h': 1.0, 'weekly': 1.0, 'prompt_fail': True}})

        result = self.run_shim(['status', '1'])
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertIn('ban check inconclusive', result.stdout)
        cached = self.run_shim(['status', '1', '--cached'])
        self.assertIn('cooldown (verification-required', cached.stdout)
        self.assertNotEqual(self.run_shim(['use', '1']).returncode, 0)

        self.set_modes({'one@example.com': {'5h': 0.0, 'weekly': 1.0}})
        result = self.run_shim(['status', '--banned'])
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertIn('ban released; cooldown (quota-exhausted', result.stdout)
        self.assertNotEqual(state.active_id(), 'acc1')

    def test_check_runs_live_prompt_only_for_banned_accounts_and_unlocks_on_release(self):
        prompt_log = Path(self.tmp.name) / 'prompts.log'
        accts = pool.load_accounts(self.root)
        accts[2]['enabled'] = False
        accts[2]['excludedReason'] = 'upstream-tos-disabled'
        pool.save_accounts(accts, self.root)

        self.set_modes({
            'one@example.com': {'5h': 0.80, 'weekly': 0.90},
            'two@example.com': {'5h': 0.70, 'weekly': 0.80},
            'three@example.com': {'5h': 1.0, 'weekly': 1.0, 'tos_banned': True},
        })
        res1 = self.run_shim(['status'], extra_env={'FAKE_PROMPT_LOG': str(prompt_log)})
        self.assertEqual(res1.returncode, 0, res1.stderr)
        self.assertIn('one@example.com (active): eligible [5h: 80.0%, weekly: 90.0%]', res1.stdout)
        self.assertIn('still banned (upstream-tos-disabled; usage showed [5h: 100.0%, weekly: 100.0%])', res1.stdout)
        self.assertIn('four@example.com: excluded (restricted)', res1.stdout)

        # Healthy enabled accounts & legacy 'restricted' must NOT receive `-p hi` probes!
        prompted = prompt_log.read_text(encoding='utf-8').splitlines() if prompt_log.exists() else []
        self.assertEqual(prompted, ['three@example.com'])
        self.assertFalse(pool.PoolState(self.root, self.fake_agy).accounts[2]['enabled'])

        # Simulate upstream ban release and re-run `agy-pool status --banned` (and `check` alias works identically).
        prompt_log.unlink(missing_ok=True)
        self.set_modes({
            'one@example.com': {'5h': 0.80, 'weekly': 0.90},
            'two@example.com': {'5h': 0.70, 'weekly': 0.80},
            'three@example.com': {'5h': 1.0, 'weekly': 1.0},
        })
        res2 = self.run_shim(['status', '--banned'], extra_env={'FAKE_PROMPT_LOG': str(prompt_log)})
        self.assertEqual(res2.returncode, 0, res2.stderr)
        self.assertIn('three@example.com: ban released! eligible [5h: 100.0%, weekly: 100.0%]', res2.stdout)
        self.assertNotIn('one@example.com', res2.stdout)
        prompted2 = prompt_log.read_text(encoding='utf-8').splitlines() if prompt_log.exists() else []
        self.assertEqual(prompted2, ['three@example.com'])
        acc3 = pool.PoolState(self.root, self.fake_agy).accounts[2]
        self.assertTrue(acc3['enabled'])
        self.assertNotIn('excludedReason', acc3)

    def test_enable_refuses_while_banned_force_sets_needs_live_verify_and_transient_keeps_excluded(self):
        accts = pool.load_accounts(self.root)
        accts[2]['enabled'] = False
        accts[2]['excludedReason'] = 'upstream-tos-disabled'
        pool.save_accounts(accts, self.root)

        self.set_modes({'three@example.com': {'5h': 1.0, 'weekly': 1.0, 'tos_banned': True}})
        res_fail = self.run_shim(['enable', '3'])
        self.assertEqual(res_fail.returncode, 1)
        self.assertIn('still restricted (upstream-tos-disabled; usage showed [5h: 100.0%, weekly: 100.0%])', res_fail.stdout)
        self.assertFalse(pool.PoolState(self.root, self.fake_agy).accounts[2]['enabled'])

        # Transient prompt failure must NEVER unlock a banned account.
        self.set_modes({'three@example.com': {'5h': 1.0, 'weekly': 1.0, 'prompt_fail': True}})
        res_inc = self.run_shim(['check', '3'])
        self.assertEqual(res_inc.returncode, 0)
        self.assertIn('ban check inconclusive', res_inc.stdout)
        self.assertFalse(pool.PoolState(self.root, self.fake_agy).accounts[2]['enabled'])

        # `--force` unlocks without live verify, clearing cache and marking `needs_live_verify`.
        res_force = self.run_shim(['enable', '3', '--force'])
        self.assertEqual(res_force.returncode, 0)
        acc3 = pool.PoolState(self.root, self.fake_agy).accounts[2]
        self.assertTrue(acc3['enabled'])
        self.assertTrue(acc3.get('needs_live_verify'))

        # Next `status 3` automatically runs `-p hi` because `needs_live_verify` is set, and re-quarantines if still banned!
        self.set_modes({'three@example.com': {'5h': 1.0, 'weekly': 1.0, 'tos_banned': True}})
        res_recheck = self.run_shim(['status', '3'])
        self.assertEqual(res_recheck.returncode, 0)
        self.assertIn('still banned (upstream-tos-disabled', res_recheck.stdout)
        acc3_after = pool.PoolState(self.root, self.fake_agy).accounts[2]
        self.assertFalse(acc3_after['enabled'])
        self.assertEqual(acc3_after.get('excludedReason'), 'upstream-tos-disabled')
        self.assertNotIn('needs_live_verify', acc3_after)

    def test_check_targeted_live_quarantines_enabled_banned_account(self):
        prompt_log = Path(self.tmp.name) / 'prompts-live.log'
        self.set_modes({
            'one@example.com': {'5h': 0.80, 'weekly': 0.90},
            'three@example.com': {'5h': 1.0, 'weekly': 1.0, 'tos_banned': True},
        })
        # `check` and `status` are unified aliases supporting the exact same arguments.
        res = self.run_shim(['check', '3', '--live'], extra_env={'FAKE_PROMPT_LOG': str(prompt_log)})
        self.assertEqual(res.returncode, 0, res.stderr)
        self.assertIn('three@example.com: still banned (upstream-tos-disabled', res.stdout)
        prompted = prompt_log.read_text(encoding='utf-8').splitlines() if prompt_log.exists() else []
        self.assertEqual(prompted, ['three@example.com'])
        acc3 = pool.PoolState(self.root, self.fake_agy).accounts[2]
        self.assertFalse(acc3['enabled'])
        self.assertEqual(acc3.get('excludedReason'), 'upstream-tos-disabled')

        # Conflicting flags fail cleanly.
        bad1 = self.run_shim(['status', '--cached', '--banned'])
        self.assertNotEqual(bad1.returncode, 0)
        bad2 = self.run_shim(['status', '1', '--banned'])
        self.assertNotEqual(bad2.returncode, 0)


if __name__ == '__main__':
    unittest.main()
