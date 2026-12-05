#!/usr/bin/env python3
"""Native per-session profile router for the Antigravity CLI (`agy`).

Routes each new `agy acp` session to an isolated `--gemini-dir` account profile
with remaining quota, letting `agy` handle OAuth refresh, project lookup,
headers, and upstream Cloud Code requests completely natively.
"""
from contextlib import contextmanager
from datetime import datetime
import fcntl
import hashlib
import json
import os
from pathlib import Path
import re
import secrets
import shutil
import sqlite3
import subprocess
import sys
import tempfile
import time

ROOT = Path(os.environ.get('AGY_POOL_ROOT') or Path(__file__).resolve().parent)
PROFILES_DIR = ROOT / 'profiles'
SHARED_SUBDIRS = ('brain', 'conversations', 'mcp', 'builtin')
SHARED_ROOT_ITEMS = ('GEMINI.md', 'AGENTS.md', 'config')
USAGE_CACHE_TTL = int(os.environ.get('AGY_POOL_USAGE_TTL', '120'))
FAILURE_CACHE_TTL = int(os.environ.get('AGY_POOL_FAILURE_TTL', '30'))
LAUNCH_PROBE_TIMEOUT = float(os.environ.get('AGY_POOL_LAUNCH_PROBE_TIMEOUT', '10'))
LAUNCH_TOTAL_BUDGET = float(os.environ.get('AGY_POOL_LAUNCH_BUDGET', '18'))
CLI_PROBE_TIMEOUT = float(os.environ.get('AGY_POOL_CLI_PROBE_TIMEOUT', '30'))
MIN_REMAINING = float(os.environ.get('AGY_POOL_MIN_REMAINING', '0.02'))
SAFE_ID_RE = re.compile(r'^[A-Za-z0-9_-]{1,64}$')
UNUSABLE_ERRORS = {'missing-token', 'invalid-token', 'invalid-app-data-dir'}


def validate_single_component(value: str, label: str) -> str:
    if not value or value in ('.', '..') or '/' in value or '\\' in value or '\x00' in value:
        raise ValueError(f'Invalid {label}: {value!r}')
    return value


def validate_account_id(account_id: str) -> str:
    if not isinstance(account_id, str) or not SAFE_ID_RE.match(account_id):
        raise ValueError(f'Unsafe account id: {account_id!r}')
    return account_id


def ensure_private_dir(path: Path) -> None:
    if path.is_symlink():
        raise SystemExit(f'Refusing symlinked pool directory: {path}')
    path.mkdir(parents=True, exist_ok=True, mode=0o700)
    st = path.lstat()
    if hasattr(os, 'getuid') and st.st_uid != os.getuid():
        raise SystemExit(f'Pool directory not owned by current user: {path}')
    os.chmod(path, 0o700)


def open_private_lock(path: Path):
    ensure_private_dir(path.parent)
    flags = os.O_CREAT | os.O_RDWR | getattr(os, 'O_NOFOLLOW', 0)
    fd = os.open(path, flags, 0o600)
    try:
        st = os.fstat(fd)
        if hasattr(os, 'getuid') and st.st_uid != os.getuid():
            raise SystemExit(f'Lock file not owned by current user: {path}')
        os.fchmod(fd, 0o600)
        return os.fdopen(fd, 'a+', encoding='utf-8')
    except Exception:
        os.close(fd)
        raise


@contextmanager
def file_lock(path: Path):
    with open_private_lock(path) as handle:
        fcntl.flock(handle, fcntl.LOCK_EX)
        try:
            yield
        finally:
            fcntl.flock(handle, fcntl.LOCK_UN)


def private_json(path: Path, value) -> None:
    ensure_private_dir(path.parent)
    if path.is_symlink():
        raise ValueError(f'Refusing to overwrite symlinked private file: {path}')
    temp = path.with_name(f'{path.name}.{secrets.token_hex(6)}')
    flags = os.O_WRONLY | os.O_CREAT | os.O_EXCL | getattr(os, 'O_NOFOLLOW', 0)
    fd = os.open(temp, flags, 0o600)
    try:
        with os.fdopen(fd, 'w', encoding='utf-8') as stream:
            json.dump(value, stream, indent=2)
            stream.write('\n')
        os.replace(temp, path)
    except Exception:
        temp.unlink(missing_ok=True)
        raise


def resolve_agy_bin(agy_override: Path | str | None = None) -> Path:
    raw = str(agy_override) if agy_override is not None else os.environ.get('AGY_BIN')
    if raw:
        candidate = Path(raw).expanduser()
    else:
        found = shutil.which('agy')
        if found:
            candidate = Path(found)
        else:
            candidate = Path.home() / '.local/bin/agy'

    if not candidate.exists():
        raise SystemExit(f'Antigravity CLI binary not found: {candidate}')
    if not os.access(candidate, os.X_OK):
        raise SystemExit(f'Antigravity CLI binary is not executable: {candidate}')

    resolved = candidate.resolve()
    self_paths = {Path(__file__).resolve(), (ROOT / 'agy').resolve()}
    if resolved in self_paths:
        raise SystemExit(f'AGY_BIN points back to the pool wrapper ({resolved}); set AGY_BIN to the real `agy` binary.')
    return candidate


def parse_iso_timestamp(value: str | None) -> float:
    if not value or not isinstance(value, str):
        return 0.0
    try:
        if value.endswith('Z'):
            value = value[:-1] + '+00:00'
        return datetime.fromisoformat(value).timestamp()
    except ValueError:
        return 0.0


def load_accounts(root: Path = ROOT) -> list[dict]:
    path = root / 'accounts.json'
    if path.is_symlink():
        raise SystemExit(f'Refusing symlinked accounts file: {path}')
    if not path.exists():
        return []
    data = json.loads(path.read_text(encoding='utf-8'))
    if not isinstance(data, list):
        raise ValueError('accounts.json must contain a JSON array')
    return data


def save_accounts(accounts: list[dict], root: Path = ROOT) -> None:
    private_json(root / 'accounts.json', accounts)


def profile_dir_for(account_id: str, root: Path = ROOT) -> Path:
    return root / 'profiles' / validate_account_id(account_id)


def build_oauth_token_payload(account: dict) -> dict | None:
    cred = account.get('credential') or {}
    refresh_token = cred.get('refresh_token')
    if not refresh_token or not isinstance(refresh_token, str):
        return None
    return {
        'token': {
            'access_token': cred.get('access_token', 'expired'),
            'token_type': 'Bearer',
            'refresh_token': refresh_token,
            'expiry': '2020-01-01T00:00:00Z',
            'expires_in': 3599,
        },
        'auth_method': 'consumer',
        'id_token_email': account.get('email', ''),
    }


def ensure_profile_token(account: dict, app_data_dir: str = 'antigravity-acp', root: Path = ROOT) -> Path | None:
    safe_app_dir = validate_single_component(app_data_dir, 'app-data-dir')
    profile = profile_dir_for(account['id'], root)
    ensure_private_dir(root / 'profiles')
    ensure_private_dir(profile)
    app_dir = profile / safe_app_dir
    ensure_private_dir(app_dir)

    token_path = app_dir / 'antigravity-oauth-token'
    if token_path.is_symlink():
        raise ValueError(f'Refusing symlinked token file: {token_path}')
    if token_path.exists():
        os.chmod(token_path, 0o600)
        return token_path
    payload = build_oauth_token_payload(account)
    if payload is None:
        return None
    private_json(token_path, payload)
    return token_path


def validate_t3_managed_dirs(t3_dir: Path, safe_app_dir: str) -> None:
    """Verify T3's profile dirs are real (non-symlinked) so antigravityManagedPath succeeds."""
    if t3_dir.is_symlink():
        raise SystemExit(f'Refusing symlinked T3 profile directory: {t3_dir}')
    t3_app = t3_dir / safe_app_dir
    if t3_app.is_symlink():
        raise SystemExit(f'T3 app-data directory must not be a symlink: {t3_app}')
    for sub in SHARED_SUBDIRS:
        p = t3_app / sub
        if p.is_symlink():
            raise SystemExit(f'T3 managed directory must not be a symlink: {p}')


def enforce_canonical_t3_binding(profile: Path, t3_dir: Path, safe_app_dir: str) -> None:
    binding_path = profile / 't3-binding.json'
    canonical_t3 = str(t3_dir.resolve())
    if binding_path.is_symlink():
        raise SystemExit(f'Refusing symlinked binding file: {binding_path}')
    if binding_path.exists():
        try:
            saved = json.loads(binding_path.read_text(encoding='utf-8'))
        except (OSError, ValueError) as exc:
            raise SystemExit(f'Corrupt T3 profile binding at {binding_path}: {exc}')
        if saved.get('t3_dir') != canonical_t3 or saved.get('app_data_dir') != safe_app_dir:
            raise SystemExit(
                f'Routed profile {profile.name} is bound to T3 profile {saved.get("t3_dir")} ({saved.get("app_data_dir")}); '
                f'refusing conflicting launch for {canonical_t3} ({safe_app_dir}) to protect active sessions.'
            )
    else:
        private_json(binding_path, {'t3_dir': canonical_t3, 'app_data_dir': safe_app_dir})


def _ensure_symlink(link: Path, target: Path, label: str) -> None:
    resolved_target = target.resolve()
    if link.is_symlink():
        if link.resolve() == resolved_target:
            return
        raise SystemExit(f'Conflicting symlink {label} at {link} -> {link.resolve()} (expected {resolved_target})')
    if link.exists():
        raise SystemExit(
            f'Preexisting non-symlink {label} at {link} blocks shared T3 inheritance; '
            f'migrate or remove {link} first.'
        )
    os.symlink(resolved_target, link)


def link_shared_t3_dirs(profile: Path, t3_dir: Path, app_data_dir: str) -> None:
    """Keep T3 brain/conversations/skills shared while isolating tokens and state."""
    safe_app_dir = validate_single_component(app_data_dir, 'app-data-dir')
    t3_resolved = t3_dir.resolve()
    if profile.resolve() == t3_resolved:
        return

    validate_t3_managed_dirs(t3_resolved, safe_app_dir)
    enforce_canonical_t3_binding(profile, t3_resolved, safe_app_dir)

    t3_app = t3_resolved / safe_app_dir
    prof_app = profile / safe_app_dir
    ensure_private_dir(t3_resolved)
    ensure_private_dir(t3_app)
    ensure_private_dir(prof_app)

    for name in SHARED_SUBDIRS:
        target = t3_app / name
        target.mkdir(parents=True, exist_ok=True, mode=0o755)
        _ensure_symlink(prof_app / name, target, f'{safe_app_dir}/{name}')

    # Inherit optional T3 antigravity-cli/skills when present.
    t3_cli_skills = t3_resolved / 'antigravity-cli/skills'
    if t3_cli_skills.exists() and not t3_cli_skills.is_symlink():
        prof_cli = profile / 'antigravity-cli'
        ensure_private_dir(prof_cli)
        _ensure_symlink(prof_cli / 'skills', t3_cli_skills, 'antigravity-cli/skills')

    for name in SHARED_ROOT_ITEMS:
        target = t3_resolved / name
        if target.exists() and not target.is_symlink():
            _ensure_symlink(profile / name, target, name)


def sync_t3_display_token(profile: Path, t3_dir: Path, app_data_dir: str) -> None:
    """Best-effort mirror of the active account token for T3's usage card."""
    safe_app_dir = validate_single_component(app_data_dir, 'app-data-dir')
    t3_resolved = t3_dir.resolve()
    if profile.resolve() == t3_resolved:
        return
    src = profile / safe_app_dir / 'antigravity-oauth-token'
    dst = t3_resolved / safe_app_dir / 'antigravity-oauth-token'
    if not src.exists():
        return
    try:
        data = json.loads(src.read_text(encoding='utf-8'))
        private_json(dst, data)
    except (OSError, ValueError) as exc:
        sys.stderr.write(f'agy-pool warning: could not sync T3 display token ({type(exc).__name__})\n')


def parse_usage_json(stdout: str, now: float) -> dict:
    try:
        payload = json.loads(stdout)
    except ValueError:
        return {'checked_at': now, 'ok': False, 'error': 'invalid-usage-json'}
    if not isinstance(payload, dict):
        return {'checked_at': now, 'ok': False, 'error': 'unexpected-usage-shape'}
    if payload.get('status') != 'SUCCESS':
        return {'checked_at': now, 'ok': False, 'error': str(payload.get('status') or 'failed')[:120]}

    cmd = payload.get('command')
    data = cmd.get('data') if isinstance(cmd, dict) else None
    groups = data.get('groups') if isinstance(data, dict) else None
    if not isinstance(groups, list):
        return {'checked_at': now, 'ok': False, 'error': 'missing-usage-groups'}

    five_hour = None
    weekly = None
    reset_5h = 0.0
    reset_weekly = 0.0
    for group in groups:
        if not isinstance(group, dict):
            continue
        buckets = group.get('buckets')
        if not isinstance(buckets, list):
            continue
        for bucket in buckets:
            if not isinstance(bucket, dict):
                continue
            window = bucket.get('window')
            frac = bucket.get('remaining_fraction')
            reset = parse_iso_timestamp(bucket.get('reset_time'))
            if window == '5h' and isinstance(frac, (int, float)) and not isinstance(frac, bool):
                five_hour = float(frac) if five_hour is None else min(five_hour, float(frac))
                reset_5h = max(reset_5h, reset)
            elif window == 'weekly' and isinstance(frac, (int, float)) and not isinstance(frac, bool):
                weekly = float(frac) if weekly is None else min(weekly, float(frac))
                reset_weekly = max(reset_weekly, reset)

    return {
        'checked_at': now,
        'five_hour': five_hour,
        'weekly': weekly,
        'reset_5h': reset_5h,
        'reset_weekly': reset_weekly,
        'ok': True,
        'error': '',
    }


def run_isolated_usage_probe(token_payload: dict, agy_bin: Path, timeout: float) -> tuple[dict, dict | None]:
    """Run `agy usage --json` in a private temporary HOME; never mutates live ACP credentials."""
    now = time.time()
    with tempfile.TemporaryDirectory(prefix='agy-usage-') as tmp:
        usage_home = Path(tmp)
        os.chmod(usage_home, 0o700)
        usage_tok = usage_home / '.gemini/antigravity-cli/antigravity-oauth-token'
        private_json(usage_tok, token_payload)

        env = {k: v for k, v in os.environ.items() if k != 'GEMINI_HOME'}
        env['HOME'] = str(usage_home)
        env['AGY_CLI_DISABLE_AUTO_UPDATE'] = 'true'
        env['AGY_ACP_FORCE_FILE_STORAGE'] = '1'

        try:
            proc = subprocess.run(
                [str(agy_bin), 'usage', '--json'],
                env=env,
                capture_output=True,
                text=True,
                timeout=timeout,
            )
        except (OSError, subprocess.TimeoutExpired) as exc:
            return {'checked_at': now, 'ok': False, 'error': type(exc).__name__}, None

        updated_token = None
        if usage_tok.exists():
            try:
                updated_token = json.loads(usage_tok.read_text(encoding='utf-8'))
            except (OSError, ValueError):
                updated_token = None

        if proc.returncode != 0:
            raw_diag = (proc.stderr or proc.stdout or '').strip()
            lines = raw_diag.splitlines()
            err = lines[0][:160] if lines else 'usage-failed'
            return {'checked_at': now, 'ok': False, 'error': err}, updated_token

        return parse_usage_json(proc.stdout, now), updated_token


class PoolState:
    def __init__(self, root: Path = ROOT, agy_bin: Path | None = None):
        self.root = Path(root)
        ensure_private_dir(self.root)
        self.agy_bin = resolve_agy_bin(agy_bin)
        self.accounts = load_accounts(self.root)
        with self.db() as db:
            db.execute('CREATE TABLE IF NOT EXISTS accounts (id TEXT PRIMARY KEY, until REAL DEFAULT 0, reason TEXT DEFAULT \'\')')
            db.execute('CREATE TABLE IF NOT EXISTS preferences (key TEXT PRIMARY KEY, value TEXT)')
            db.execute('CREATE TABLE IF NOT EXISTS events (at REAL, account TEXT, endpoint TEXT, outcome TEXT)')
            db.execute('''CREATE TABLE IF NOT EXISTS quota_cache (
                id TEXT PRIMARY KEY,
                checked_at REAL DEFAULT 0,
                five_hour REAL,
                weekly REAL,
                reset_5h REAL DEFAULT 0,
                reset_weekly REAL DEFAULT 0,
                ok INTEGER DEFAULT 0,
                error TEXT DEFAULT ''
            )''')
        db_path = self.root / 'state.sqlite'
        if db_path.exists() and not db_path.is_symlink():
            os.chmod(db_path, 0o600)

    def db(self) -> sqlite3.Connection:
        return sqlite3.connect(self.root / 'state.sqlite', timeout=15)

    def active_id(self) -> str | None:
        with self.db() as db:
            row = db.execute("SELECT value FROM preferences WHERE key='active'").fetchone()
            return row[0] if row else None

    def set_active(self, account: dict) -> None:
        with self.db() as db:
            db.execute("INSERT OR REPLACE INTO preferences VALUES ('active', ?)", (account['id'],))

    def set_cooldown(self, account_id: str, until_ts: float, reason: str) -> None:
        with self.db() as db:
            db.execute('INSERT OR REPLACE INTO accounts VALUES (?, ?, ?)', (account_id, until_ts, reason))

    def clear_cooldown(self, account_id: str) -> None:
        with self.db() as db:
            db.execute('DELETE FROM accounts WHERE id = ?', (account_id,))

    def invalidate_account_state(self, account_id: str) -> None:
        with self.db() as db:
            db.execute('DELETE FROM accounts WHERE id = ?', (account_id,))
            db.execute('DELETE FROM quota_cache WHERE id = ?', (account_id,))

    def record_event(self, account_id: str, route: str, outcome: str) -> None:
        with self.db() as db:
            db.execute('INSERT INTO events VALUES (?, ?, ?, ?)', (time.time(), account_id, route, outcome))
            db.execute('DELETE FROM events WHERE rowid NOT IN (SELECT rowid FROM events ORDER BY rowid DESC LIMIT 100)')

    def get_quota(self, account_id: str) -> dict | None:
        with self.db() as db:
            row = db.execute(
                'SELECT checked_at, five_hour, weekly, reset_5h, reset_weekly, ok, error FROM quota_cache WHERE id = ?',
                (account_id,),
            ).fetchone()
        if not row:
            return None
        return {
            'checked_at': row[0],
            'five_hour': row[1],
            'weekly': row[2],
            'reset_5h': row[3],
            'reset_weekly': row[4],
            'ok': bool(row[5]),
            'error': row[6],
        }

    def save_quota(self, account_id: str, info: dict) -> None:
        with self.db() as db:
            db.execute(
                'INSERT OR REPLACE INTO quota_cache VALUES (?, ?, ?, ?, ?, ?, ?, ?)',
                (
                    account_id,
                    info.get('checked_at', time.time()),
                    info.get('five_hour'),
                    info.get('weekly'),
                    info.get('reset_5h', 0.0),
                    info.get('reset_weekly', 0.0),
                    1 if info.get('ok') else 0,
                    info.get('error', ''),
                ),
            )

    def probe_usage(
        self,
        account: dict,
        app_data_dir: str = 'antigravity-acp',
        force: bool = False,
        ttl: int = USAGE_CACHE_TTL,
        timeout: float = CLI_PROBE_TIMEOUT,
    ) -> dict:
        acct_id = validate_account_id(account['id'])
        lock_path = self.root / 'locks' / f'{acct_id}.lock'
        with file_lock(lock_path):
            cached = self.get_quota(acct_id)
            now = time.time()
            if not force and cached:
                age = now - cached['checked_at']
                if cached['ok'] and age < ttl:
                    return cached
                if not cached['ok'] and cached.get('error') not in UNUSABLE_ERRORS and age < FAILURE_CACHE_TTL:
                    return cached

            try:
                token_path = ensure_profile_token(account, app_data_dir, self.root)
            except (OSError, ValueError):
                info = {'checked_at': now, 'ok': False, 'error': 'invalid-app-data-dir'}
                self.save_quota(acct_id, info)
                return info

            if token_path is None:
                info = {'checked_at': now, 'ok': False, 'error': 'missing-token'}
                self.save_quota(acct_id, info)
                return info

            try:
                token_payload = json.loads(token_path.read_text(encoding='utf-8'))
            except (OSError, ValueError):
                info = {'checked_at': now, 'ok': False, 'error': 'invalid-token'}
                self.save_quota(acct_id, info)
                return info

            info, _updated = run_isolated_usage_probe(token_payload, self.agy_bin, timeout)
            self.save_quota(acct_id, info)

            if info.get('ok'):
                five_hour = info.get('five_hour')
                weekly = info.get('weekly')
                if (five_hour is not None and five_hour <= 0.0) or (weekly is not None and weekly <= 0.0):
                    exhaust_until = max(
                        info.get('reset_5h', 0.0) if (five_hour is not None and five_hour <= 0.0) else 0.0,
                        info.get('reset_weekly', 0.0) if (weekly is not None and weekly <= 0.0) else 0.0,
                        time.time() + 300,
                    )
                    self.set_cooldown(acct_id, exhaust_until, 'quota-exhausted')
                else:
                    self.clear_cooldown(acct_id)
            return info

    def select_account(self, app_data_dir: str = 'antigravity-acp', refresh_usage: bool = True) -> dict | None:
        enabled = [a for a in self.accounts if a.get('enabled', True)]
        if not enabled:
            return None

        now = time.time()
        with self.db() as db:
            cooldowns = {r[0]: (r[1], r[2]) for r in db.execute('SELECT id, until, reason FROM accounts')}

        active_id = self.active_id()
        # Probe active account first if refresh_usage is enabled, staying within total launch budget.
        ordered_enabled = sorted(enabled, key=lambda a: a['id'] != active_id)
        deadline = time.monotonic() + LAUNCH_TOTAL_BUDGET
        quotas: dict[str, dict] = {}
        for acct in ordered_enabled:
            cached = self.get_quota(acct['id']) or {}
            if not refresh_usage:
                quotas[acct['id']] = cached
                continue
            remaining_budget = deadline - time.monotonic()
            if remaining_budget <= 1.0:
                quotas[acct['id']] = cached
                continue
            quotas[acct['id']] = self.probe_usage(
                acct,
                app_data_dir=app_data_dir,
                force=False,
                timeout=min(LAUNCH_PROBE_TIMEOUT, remaining_budget),
            )

        with self.db() as db:
            cooldowns = {r[0]: (r[1], r[2]) for r in db.execute('SELECT id, until, reason FROM accounts')}

        # Tiers:
        # 3 = verified healthy (>= MIN_REMAINING)
        # 2 = verified low-but-nonzero (> 0)
        # 1 = unknown / transient probe failure (not unusable, not cooling down)
        scored: list[tuple[int, int, float, dict]] = []
        for acct in enabled:
            until, _reason = cooldowns.get(acct['id'], (0.0, ''))
            info = quotas.get(acct['id']) or {}
            if info.get('ok'):
                five_h = info.get('five_hour')
                wk = info.get('weekly')
                if (five_h is not None and five_h <= 0.0) or (wk is not None and wk <= 0.0):
                    continue
                if until > now:
                    continue
                min_frac = min(
                    five_h if five_h is not None else 1.0,
                    wk if wk is not None else 1.0,
                )
                tier = 3 if min_frac >= MIN_REMAINING else 2
                is_active = 1 if acct['id'] == active_id else 0
                scored.append((tier, is_active, five_h if five_h is not None else 1.0, acct))
            else:
                if info.get('error') in UNUSABLE_ERRORS or until > now:
                    continue
                try:
                    if ensure_profile_token(acct, app_data_dir, self.root) is None:
                        continue
                except (OSError, ValueError):
                    continue
                is_active = 1 if acct['id'] == active_id else 0
                scored.append((1, is_active, 0.0, acct))

        if not scored:
            return None

        scored.sort(key=lambda item: (item[0], item[1], item[2]), reverse=True)
        chosen = scored[0][3]
        if chosen['id'] != active_id:
            self.set_active(chosen)
            self.record_event(chosen['id'], 'acp:select', 'switched-account')
        else:
            self.record_event(chosen['id'], 'acp:select', 'active-account')
        return chosen


def is_routable_acp(args: list[str]) -> bool:
    if not args or args[0] != 'acp':
        return False
    for arg in args[1:]:
        if arg == '--':
            break
        if arg in ('--login', '--help', '-h'):
            return False
    return True


def parse_acp_dir_args(args: list[str]) -> tuple[Path | None, str]:
    gemini_dir = None
    app_data_dir = 'antigravity-acp'
    i = 0
    while i < len(args):
        arg = args[i]
        if arg == '--':
            break
        if arg in ('--gemini-dir', '--gemini_dir') and i + 1 < len(args):
            gemini_dir = Path(args[i + 1])
            i += 2
            continue
        if arg.startswith('--gemini-dir=') or arg.startswith('--gemini_dir='):
            gemini_dir = Path(arg.split('=', 1)[1])
        elif arg in ('--app-data-dir', '--app_data_dir') and i + 1 < len(args):
            app_data_dir = args[i + 1]
            i += 2
            continue
        elif arg.startswith('--app-data-dir=') or arg.startswith('--app_data_dir='):
            app_data_dir = arg.split('=', 1)[1]
        i += 1
    validate_single_component(app_data_dir, 'app-data-dir')
    return gemini_dir, app_data_dir


def replace_gemini_dir_arg(args: list[str], new_dir: Path) -> list[str]:
    out = []
    replaced = False
    i = 0
    while i < len(args):
        arg = args[i]
        if arg == '--':
            if not replaced:
                out.extend(['--gemini-dir', str(new_dir)])
                replaced = True
            out.extend(args[i:])
            break
        if arg in ('--gemini-dir', '--gemini_dir') and i + 1 < len(args):
            out.extend([arg, str(new_dir)])
            replaced = True
            i += 2
            continue
        if arg.startswith('--gemini-dir='):
            out.append(f'--gemini-dir={new_dir}')
            replaced = True
        elif arg.startswith('--gemini_dir='):
            out.append(f'--gemini_dir={new_dir}')
            replaced = True
        else:
            out.append(arg)
        i += 1
    if not replaced:
        out.extend(['--gemini-dir', str(new_dir)])
    return out


def run_acp(args: list[str], root: Path = ROOT, agy_bin: Path | None = None) -> int:
    ensure_private_dir(root)
    t3_dir, app_data_dir = parse_acp_dir_args(args)
    resolved_agy = resolve_agy_bin(agy_bin)

    # Probe stale accounts outside the short global selection lock; per-account locks coalesce concurrent probes.
    state = PoolState(root, resolved_agy)
    if not state.accounts:
        raise SystemExit('No accounts enrolled. Run `agy-pool add`.')

    enabled = [a for a in state.accounts if a.get('enabled', True)]
    active_id = state.active_id()
    ordered = sorted(enabled, key=lambda a: a['id'] != active_id)
    deadline = time.monotonic() + LAUNCH_TOTAL_BUDGET
    for acct in ordered:
        remaining = deadline - time.monotonic()
        if remaining <= 1.0:
            break
        state.probe_usage(
            acct,
            app_data_dir=app_data_dir,
            force=False,
            timeout=min(LAUNCH_PROBE_TIMEOUT, remaining),
        )

    with file_lock(root / 'pool.lock'):
        state = PoolState(root, resolved_agy)
        account = state.select_account(app_data_dir=app_data_dir, refresh_usage=False)
        if account is None:
            raise SystemExit('All enrolled Antigravity accounts are currently exhausted, cooling down, or missing tokens. Run `agy-pool status`.')

        profile = profile_dir_for(account['id'], root)
        token_path = ensure_profile_token(account, app_data_dir, root)
        if token_path is None:
            raise SystemExit(f"Account {account.get('email', account['id'])} has no usable native token.")

        if t3_dir is not None:
            link_shared_t3_dirs(profile, t3_dir, app_data_dir)
            sync_t3_display_token(profile, t3_dir, app_data_dir)

    rewritten = replace_gemini_dir_arg(args, profile)
    os.environ['GEMINI_HOME'] = str(profile)
    os.execv(str(resolved_agy), [str(resolved_agy), *rewritten])
    return 0


def format_pct(fraction: float | None) -> str:
    if fraction is None:
        return '?'
    return f'{fraction * 100:.1f}%'


def cmd_status(state: PoolState, refresh: bool = True) -> None:
    now = time.time()
    with state.db() as db:
        cooldowns = {r[0]: (r[1], r[2]) for r in db.execute('SELECT id, until, reason FROM accounts')}
    active = state.active_id()

    for index, account in enumerate(state.accounts, 1):
        email = account.get('email', 'email unavailable')
        marker = ' (active)' if account['id'] == active else ''
        if not account.get('enabled', True):
            reason = account.get('excludedReason') or 'account restricted or disabled'
            print(f'Account {index} — {email}{marker}: excluded ({reason})')
            continue

        info = state.probe_usage(account, force=refresh) if refresh else (state.get_quota(account['id']) or {})
        with state.db() as db:
            row = db.execute('SELECT until, reason FROM accounts WHERE id = ?', (account['id'],)).fetchone()
        until, reason = row if row else cooldowns.get(account['id'], (0.0, ''))
        if info.get('ok'):
            q5 = format_pct(info.get('five_hour'))
            qw = format_pct(info.get('weekly'))
            if until > now:
                wait_s = max(1, int(until - now))
                print(f'Account {index} — {email}{marker}: cooldown ({reason}, retry in {wait_s}s) [5h: {q5}, weekly: {qw}]')
            else:
                print(f'Account {index} — {email}{marker}: eligible [5h: {q5}, weekly: {qw}]')
        elif until > now:
            wait_s = max(1, int(until - now))
            print(f'Account {index} — {email}{marker}: {reason}; retry in {wait_s}s')
        else:
            err = info.get('error') or 'not checked'
            print(f'Account {index} — {email}{marker}: ready (quota probe: {err})')


def cmd_add(root: Path = ROOT, agy_bin: Path | None = None) -> int:
    ensure_private_dir(root)
    resolved_agy = resolve_agy_bin(agy_bin)
    ensure_private_dir(root / 'sign-ins')
    sign_in_dir = Path(tempfile.mkdtemp(prefix='signin-', dir=str(root / 'sign-ins')))
    os.chmod(sign_in_dir, 0o700)
    env = dict(os.environ, GEMINI_HOME=str(sign_in_dir), AGY_ACP_FORCE_FILE_STORAGE='1', AGY_CLI_DISABLE_AUTO_UPDATE='true')
    try:
        res = subprocess.run(
            [str(resolved_agy), 'acp', '--gemini-dir', str(sign_in_dir), '--app-data-dir', 'antigravity-acp', '--login'],
            env=env,
        )
        oauth_file = sign_in_dir / 'antigravity-acp/antigravity-oauth-token'
        acp_file = sign_in_dir / 'antigravity-acp/acp_token.json'
        if res.returncode != 0 or (not oauth_file.exists() and not acp_file.exists()):
            return res.returncode or 1

        email = ''
        credential = {}
        oauth_payload = None
        if oauth_file.exists():
            oauth_payload = json.loads(oauth_file.read_text(encoding='utf-8'))
            email = oauth_payload.get('id_token_email') or ''
            tok = oauth_payload.get('token') or {}
            if tok.get('refresh_token'):
                credential['refresh_token'] = tok['refresh_token']
        if acp_file.exists():
            acp_data = json.loads(acp_file.read_text(encoding='utf-8'))
            if not any(s.endswith('/aicode') for s in acp_data.get('scopes', [])):
                raise SystemExit('Sign-in did not grant native Antigravity access; account not added.')
            credential = acp_data

        refresh_token = credential.get('refresh_token') or ''
        if not refresh_token:
            raise SystemExit('Sign-in did not produce a refresh token; account not added.')

        if oauth_payload is None:
            oauth_payload = build_oauth_token_payload({'email': email, 'credential': credential})

        usage_info, updated_token = run_isolated_usage_probe(oauth_payload, resolved_agy, CLI_PROBE_TIMEOUT)
        if not usage_info.get('ok'):
            raise SystemExit(f"Native `agy usage` verification failed: {usage_info.get('error', 'unknown')}")
        if isinstance(updated_token, dict):
            email = updated_token.get('id_token_email') or email
            oauth_payload = updated_token

        identity = hashlib.sha256((email or refresh_token).casefold().encode()).hexdigest()
        account_id = hashlib.sha256(refresh_token.encode()).hexdigest()[:20]

        with file_lock(root / 'pool.lock'):
            accounts = load_accounts(root)
            existing = next(
                (a for a in accounts if (email and (a.get('email') or '').casefold() == email.casefold()) or a.get('identity') == identity or a['id'] == account_id),
                None,
            )
            if existing:
                if not existing.get('enabled', True):
                    raise SystemExit('This account was excluded. Resolve its upstream restriction before enrollment.')
                target_id = validate_account_id(existing['id'])
                existing['credential'] = credential
                existing['identity'] = identity
                if email:
                    existing['email'] = email
            else:
                target_id = validate_account_id(account_id)
                accounts.append({
                    'id': target_id,
                    'identity': identity,
                    'email': email,
                    'enabled': True,
                    'credential': credential,
                })

            profile = profile_dir_for(target_id, root)
            token_path = profile / 'antigravity-acp/antigravity-oauth-token'
            backup_token = token_path.read_text(encoding='utf-8') if token_path.exists() else None
            try:
                private_json(token_path, oauth_payload)
                save_accounts(accounts, root)
            except Exception:
                if backup_token is not None:
                    private_json(token_path, json.loads(backup_token))
                raise

            state = PoolState(root, resolved_agy)
            state.invalidate_account_state(target_id)
            state.save_quota(target_id, usage_info)
        print(f'Enrolled {email or target_id}. New Antigravity sessions can use it automatically.')
        return 0
    finally:
        shutil.rmtree(sign_in_dir, ignore_errors=True)


def cmd_use(root: Path, agy_bin: Path | None, selector: str) -> int:
    with file_lock(root / 'pool.lock'):
        state = PoolState(root, agy_bin)
        chosen = None
        if selector.isdigit():
            idx = int(selector)
            if 1 <= idx <= len(state.accounts):
                chosen = state.accounts[idx - 1]
        else:
            chosen = next((a for a in state.accounts if (a.get('email') or '').casefold() == selector.casefold()), None)
        if chosen is None:
            raise SystemExit(f'Account not found: {selector}')
        if not chosen.get('enabled', True):
            raise SystemExit(f"Account {chosen.get('email', chosen['id'])} is excluded.")
        state.clear_cooldown(chosen['id'])
        state.set_active(chosen)
        ensure_profile_token(chosen, 'antigravity-acp', state.root)
        print(f"Active Antigravity account set to {chosen.get('email', chosen['id'])} (effective on next new session).")
    return 0


def main() -> int:
    args = sys.argv[1:]
    route_only = os.environ.get('AGY_POOL_MODE') == 'route'

    if not route_only:
        if args == ['add']:
            return cmd_add(ROOT)
        if args in (['status'], ['status', '--cached'], ['check'], ['refresh']):
            state = PoolState(ROOT)
            if args == ['check']:
                for index, account in enumerate(state.accounts, 1):
                    email = account.get('email', account['id'])
                    if not account.get('enabled', True):
                        print(f'Account {index} — {email}: excluded')
                        continue
                    info = state.probe_usage(account, force=True)
                    if info['ok']:
                        print(f"Account {index} — {email}: verified via agy usage [5h: {format_pct(info.get('five_hour'))}, weekly: {format_pct(info.get('weekly'))}]")
                    else:
                        print(f"Account {index} — {email}: check failed ({info.get('error')})")
                return 0
            cmd_status(state, refresh=(args != ['status', '--cached']))
            return 0
        if len(args) == 2 and args[0] == 'use':
            return cmd_use(ROOT, None, args[1])

    if is_routable_acp(args):
        return run_acp(args, ROOT)

    resolved_agy = resolve_agy_bin()
    os.execv(str(resolved_agy), [str(resolved_agy), *args])
    return 0


if __name__ == '__main__':
    sys.exit(main())
