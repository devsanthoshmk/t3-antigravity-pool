import contextlib
import io
import json
import os
from pathlib import Path
import subprocess
import sys
import tempfile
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
    home = Path(os.environ['HOME'])
    tok = home / '.gemini/antigravity-cli/antigravity-oauth-token'
    data = json.loads(tok.read_text())
    email = data.get('id_token_email', '')
    mode_file = Path(os.environ['FAKE_MODES'])
    modes = json.loads(mode_file.read_text()) if mode_file.exists() else {}
    m = modes.get(email, {'5h': 0.8, 'weekly': 0.9})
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

print(json.dumps({'args': args, 'gemini_home': os.environ.get('GEMINI_HOME')}))
'''


class ApproachATests(unittest.TestCase):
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
            {'id': 'acc3', 'email': 'three@example.com', 'enabled': False, 'excludedReason': 'restricted', 'credential': {'refresh_token': 'r3'}},
        ]
        pool.save_accounts(accounts, self.root)

    def tearDown(self):
        os.environ.pop('FAKE_MODES', None)
        self.tmp.cleanup()

    def set_modes(self, modes: dict):
        self.modes_file.write_text(json.dumps(modes), encoding='utf-8')

    def run_shim(self, args: list[str], route_only: bool = False) -> subprocess.CompletedProcess:
        env = dict(os.environ, AGY_POOL_ROOT=str(self.root), AGY_BIN=str(self.fake_agy), FAKE_MODES=str(self.modes_file))
        if route_only:
            env['AGY_POOL_MODE'] = 'route'
        else:
            env.pop('AGY_POOL_MODE', None)
        return subprocess.run([sys.executable, str(Path(pool.__file__).resolve()), *args], env=env, capture_output=True, text=True, timeout=20)

    def test_sticky_active_and_low_quota_rotation(self):
        self.set_modes({
            'one@example.com': {'5h': 0.50, 'weekly': 0.90},
            'two@example.com': {'5h': 0.90, 'weekly': 0.90},
        })
        state = pool.PoolState(self.root, self.fake_agy)
        state.set_active(state.accounts[0])
        self.assertEqual(state.select_account(refresh_usage=True)['id'], 'acc1')

        # Active account drops below threshold -> switches to acc2
        self.set_modes({
            'one@example.com': {'5h': 0.01, 'weekly': 0.90},
            'two@example.com': {'5h': 0.75, 'weekly': 0.85},
        })
        state.invalidate_account_state('acc1')
        state.invalidate_account_state('acc2')
        state.set_active(state.accounts[0])
        chosen = state.select_account(refresh_usage=True)
        self.assertEqual(chosen['id'], 'acc2')
        self.assertEqual(state.active_id(), 'acc2')

    def test_failed_probe_never_outranks_verified_account_and_handles_bad_output(self):
        # acc1 is active but its probe fails (whitespace stderr); acc2 is verified healthy -> acc2 must win.
        self.set_modes({
            'one@example.com': {'whitespace_err': True},
            'two@example.com': {'5h': 0.60, 'weekly': 0.60},
        })
        state = pool.PoolState(self.root, self.fake_agy)
        state.set_active(state.accounts[0])
        chosen = state.select_account(refresh_usage=True)
        self.assertEqual(chosen['id'], 'acc2')

        # Malformed JSON and unexpected shape must not raise.
        self.set_modes({'one@example.com': {'bad_json': True}, 'two@example.com': {'bad_shape': True}})
        state.invalidate_account_state('acc1')
        state.invalidate_account_state('acc2')
        chosen_fallback = state.select_account(refresh_usage=True)
        self.assertIsNotNone(chosen_fallback)

    def test_missing_token_account_excluded_from_selection(self):
        pool.save_accounts([
            {'id': 'acc_notok', 'email': 'notok@example.com', 'enabled': True, 'credential': {}},
            {'id': 'acc2', 'email': 'two@example.com', 'enabled': True, 'credential': {'refresh_token': 'r2'}},
        ], self.root)
        self.set_modes({'two@example.com': {'5h': 0.50, 'weekly': 0.50}})
        state = pool.PoolState(self.root, self.fake_agy)
        state.set_active(state.accounts[0])
        self.assertEqual(state.select_account(refresh_usage=True)['id'], 'acc2')

    def test_zero_quota_sets_cooldown_and_transient_failure_preserves_it(self):
        self.set_modes({
            'one@example.com': {'5h': 0.0, 'weekly': 0.8},
            'two@example.com': {'5h': 0.0, 'weekly': 0.0},
        })
        state = pool.PoolState(self.root, self.fake_agy)
        self.assertIsNone(state.select_account(refresh_usage=True))

        # Transient failure must preserve existing cooldown on acc1.
        self.set_modes({'one@example.com': {'fail': True}, 'two@example.com': {'fail': True}})
        state.probe_usage(state.accounts[0], force=True)
        with state.db() as db:
            row = db.execute("SELECT reason FROM accounts WHERE id='acc1'").fetchone()
        self.assertEqual(row[0], 'quota-exhausted')

        # Re-enrollment recovery clears cooldown + quota cache.
        state.invalidate_account_state('acc1')
        with state.db() as db:
            self.assertIsNone(db.execute("SELECT 1 FROM accounts WHERE id='acc1'").fetchone())

    def test_second_t3_profile_blocked_and_preexisting_dir_reported(self):
        t3_one = Path(self.tmp.name) / 't3-one'
        t3_two = Path(self.tmp.name) / 't3-two'
        t3_one.mkdir()
        t3_two.mkdir()
        (t3_one / 'GEMINI.md').write_text('# Rules', encoding='utf-8')
        (t3_one / 'AGENTS.md').write_text('# Agents', encoding='utf-8')
        (t3_one / 'antigravity-cli/skills').mkdir(parents=True)

        state = pool.PoolState(self.root, self.fake_agy)
        prof = pool.profile_dir_for('acc1', self.root)
        pool.ensure_profile_token(state.accounts[0], 'antigravity-acp', self.root)
        pool.link_shared_t3_dirs(prof, t3_one, 'antigravity-acp')
        pool.sync_t3_display_token(prof, t3_one, 'antigravity-acp')

        # T3 side must stay non-symlinked; full config inheritance must be present.
        self.assertFalse((t3_one / 'antigravity-acp/brain').is_symlink())
        self.assertTrue((prof / 'AGENTS.md').is_symlink())
        self.assertTrue((prof / 'antigravity-cli/skills').is_symlink())

        # Second T3 profile targeting same routed profile must fail cleanly.
        with self.assertRaises(SystemExit):
            pool.link_shared_t3_dirs(prof, t3_two, 'antigravity-acp')

        # Preexisting real directory on routed profile side must raise instead of silently diverging.
        prof2 = pool.profile_dir_for('acc2', self.root)
        (prof2 / 'antigravity-acp/brain').mkdir(parents=True)
        with self.assertRaises(SystemExit):
            pool.link_shared_t3_dirs(prof2, t3_one, 'antigravity-acp')

    def test_path_validation_and_self_recursion_guard(self):
        with self.assertRaises(ValueError):
            pool.validate_account_id('../escape')
        with self.assertRaises(ValueError):
            pool.validate_single_component('../bad', 'app-data-dir')
        with self.assertRaises(ValueError):
            pool.parse_acp_dir_args(['acp', '--app-data-dir', 'a/b'])
        with self.assertRaises(SystemExit):
            pool.resolve_agy_bin(Path(pool.__file__))

    def test_execv_dispatch_and_route_mode(self):
        t3_dir = Path(self.tmp.name) / 't3-live'
        t3_dir.mkdir()
        self.set_modes({'one@example.com': {'5h': 0.7, 'weekly': 0.8}, 'two@example.com': {'5h': 0.4, 'weekly': 0.8}})

        # Ordinary ACP launch via route shim rewrites --gemini-dir.
        res_acp = self.run_shim(['acp', '--gemini-dir', str(t3_dir), '--app-data-dir', 'antigravity-acp'], route_only=True)
        self.assertEqual(res_acp.returncode, 0, res_acp.stderr)
        out = json.loads(res_acp.stdout)
        self.assertIn(str(self.root / 'profiles/acc1'), out['args'])
        self.assertEqual(out['gemini_home'], str(self.root / 'profiles/acc1'))

        # Login/help/usage bypass routing untouched.
        res_login = self.run_shim(['acp', '--login', '--gemini-dir', str(t3_dir)], route_only=True)
        self.assertEqual(json.loads(res_login.stdout)['args'], ['acp', '--login', '--gemini-dir', str(t3_dir)])
        res_help = self.run_shim(['acp', '--help'], route_only=True)
        self.assertEqual(json.loads(res_help.stdout)['args'], ['acp', '--help'])

        # Route mode must not shadow native `agy status` if `agy` ever adds one.
        res_route_status = self.run_shim(['status'], route_only=True)
        self.assertEqual(json.loads(res_route_status.stdout)['args'], ['status'])

        # Admin mode runs pool status.
        res_admin_status = self.run_shim(['status', '--cached'], route_only=False)
        self.assertEqual(res_admin_status.returncode, 0)
        self.assertIn('one@example.com', res_admin_status.stdout)

    def test_multiprocess_concurrent_launches_and_status(self):
        t3_dir = Path(self.tmp.name) / 't3-concurrent'
        t3_dir.mkdir()
        self.set_modes({
            'one@example.com': {'5h': 0.85, 'weekly': 0.9, 'sleep': 0.15},
            'two@example.com': {'5h': 0.55, 'weekly': 0.9, 'sleep': 0.15},
        })
        env_route = dict(os.environ, AGY_POOL_ROOT=str(self.root), AGY_BIN=str(self.fake_agy), FAKE_MODES=str(self.modes_file), AGY_POOL_MODE='route')
        env_admin = dict(os.environ, AGY_POOL_ROOT=str(self.root), AGY_BIN=str(self.fake_agy), FAKE_MODES=str(self.modes_file))

        p1 = subprocess.Popen([sys.executable, str(Path(pool.__file__).resolve()), 'acp', '--gemini-dir', str(t3_dir)], env=env_route, stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True)
        p2 = subprocess.Popen([sys.executable, str(Path(pool.__file__).resolve()), 'acp', '--gemini-dir', str(t3_dir)], env=env_route, stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True)
        p3 = subprocess.Popen([sys.executable, str(Path(pool.__file__).resolve()), 'status'], env=env_admin, stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True)
        for proc in (p1, p2, p3):
            out, err = proc.communicate(timeout=20)
            self.assertEqual(proc.returncode, 0, err)
            self.assertTrue(out.strip())


if __name__ == '__main__':
    unittest.main()
