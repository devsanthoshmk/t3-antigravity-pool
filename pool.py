#!/usr/bin/env python3
"""Native per-session profile router & idle-boundary supervisor for Antigravity (`agy`).

Routes each `agy acp` session to an isolated `--gemini-dir` account profile with
remaining quota while keeping `agy` unmodified for OAuth refresh, project lookup,
headers, and upstream Cloud Code requests. When enabled, the ACP stdio supervisor
monitors settled turn boundaries and retires idle sessions once the current
account drops below the configured quota reserve so T3 Code relaunches seamlessly
on a healthier account on the next turn.
"""
from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager
import ctypes
from datetime import datetime
import fcntl
import hashlib
import json
import math
import os
from pathlib import Path
import re
import secrets
import selectors
import shutil
import signal
import sqlite3
import subprocess
import sys
import tempfile
import threading
import time

ROOT = Path(os.environ.get('AGY_POOL_ROOT') or Path(__file__).resolve().parent)
SHARED_SUBDIRS = ('brain', 'conversations', 'mcp', 'builtin')
SHARED_ROOT_ITEMS = ('GEMINI.md', 'AGENTS.md', 'config')

USAGE_CACHE_TTL = max(1, int(os.environ.get('AGY_POOL_USAGE_TTL', '300')))
FAILURE_CACHE_TTL = max(1, int(os.environ.get('AGY_POOL_FAILURE_TTL', '30')))
ROUTING_CACHE_MAX_AGE = max(USAGE_CACHE_TTL, int(os.environ.get('AGY_POOL_ROUTING_CACHE_MAX_AGE', '1800')))
ACTIVE_TRANSIENT_GRACE_AGE = max(60, int(os.environ.get('AGY_POOL_ACTIVE_GRACE_AGE', '900')))
ACTIVE_TRANSIENT_GRACE_ERRORS = max(0, int(os.environ.get('AGY_POOL_ACTIVE_GRACE_ERRORS', '1')))
LAUNCH_PROBE_TIMEOUT = max(1.0, float(os.environ.get('AGY_POOL_LAUNCH_PROBE_TIMEOUT', '8')))
LAUNCH_TOTAL_BUDGET = max(2.0, float(os.environ.get('AGY_POOL_LAUNCH_BUDGET', '12')))
CLI_PROBE_TIMEOUT = max(1.0, float(os.environ.get('AGY_POOL_CLI_PROBE_TIMEOUT', '30')))
RETIRE_PROBE_DEBOUNCE = max(0.0, float(os.environ.get('AGY_POOL_RETIRE_DEBOUNCE', '120')))
EXPEDITED_PROBE_MIN_INTERVAL = max(0.0, float(os.environ.get('AGY_POOL_EXPEDITED_MIN_INTERVAL', '20')))
VERIFICATION_COOLDOWN_SECONDS = max(60, int(os.environ.get('AGY_POOL_VERIFICATION_COOLDOWN', '3600')))
SETTLE_QUIET_SECONDS = max(0.05, float(os.environ.get('AGY_POOL_SETTLE_SECONDS', '1.5')))
AUTO_RETIRE_DEFAULT = os.environ.get('AGY_POOL_AUTO_RETIRE', '1') != '0'
BLOCKING_LAUNCH_PROBE = os.environ.get('AGY_POOL_BLOCKING_LAUNCH_PROBE', '0') == '1'

SAFE_ID_RE = re.compile(r'^[A-Za-z0-9_-]{1,64}$')
CONV_ID_RE = re.compile(r'^[A-Za-z0-9._-]{1,128}$')
UNUSABLE_ERRORS = {'missing-token', 'invalid-token', 'invalid-app-data-dir'}
RESTRICTED_EXCLUDED_REASONS = {'upstream-tos-disabled', 'verification-required'}
QUOTA_TEXT_HINT_RE = re.compile(r'(?:RESOURCE_EXHAUSTED|QUOTA_EXHAUSTED|\b429\b|quota|rate.?limit)', re.IGNORECASE)
TOS_DISABLED_RE = re.compile(
    r'(?:this service has been disabled in this account.*?(?:terms of service|antigravity\.google/appeal)'
    r'|(?:permission_denied|\b403\b).*?this service has been disabled in this account)',
    re.IGNORECASE | re.DOTALL,
)


def parse_min_remaining(raw: str | None = None) -> float:
    val = os.environ.get('AGY_POOL_MIN_REMAINING', '0.10') if raw is None else raw
    try:
        parsed = float(val)
    except (TypeError, ValueError) as exc:
        raise SystemExit(f'Invalid AGY_POOL_MIN_REMAINING ({val!r}): {exc}') from exc
    if not math.isfinite(parsed) or parsed < 0.0 or parsed >= 1.0:
        raise SystemExit(f'AGY_POOL_MIN_REMAINING must be finite in [0.0, 1.0), got {parsed!r}')
    return parsed


MIN_REMAINING = parse_min_remaining()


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
def file_lock(path: Path, deadline: float | None = None):
    with open_private_lock(path) as handle:
        if deadline is None:
            fcntl.flock(handle, fcntl.LOCK_EX)
        else:
            while True:
                try:
                    fcntl.flock(handle, fcntl.LOCK_EX | fcntl.LOCK_NB)
                    break
                except BlockingIOError:
                    if time.monotonic() >= deadline:
                        raise TimeoutError(f'Timed out waiting for lock {path.name}')
                    time.sleep(min(0.05, max(0.005, deadline - time.monotonic())))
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
        candidate = Path(found) if found else (Path.home() / '.local/bin/agy')

    if not candidate.exists():
        raise SystemExit(f'Antigravity CLI binary not found: {candidate}')
    if not os.access(candidate, os.X_OK):
        raise SystemExit(f'Antigravity CLI binary is not executable: {candidate}')

    resolved = candidate.resolve()
    self_paths = {
        Path(__file__).resolve(),
        (ROOT / 'agy').resolve(),
        (Path.home() / '.local/bin/agy-pool').resolve(),
    }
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


def clear_t3_display_token(t3_dir: Path, app_data_dir: str) -> None:
    safe_app_dir = validate_single_component(app_data_dir, 'app-data-dir')
    dst = t3_dir.resolve() / safe_app_dir / 'antigravity-oauth-token'
    try:
        if dst.exists() and not dst.is_symlink():
            dst.unlink()
    except OSError:
        pass


def collect_t3_bindings(accounts: list[dict], root: Path) -> list[tuple[Path, str]]:
    seen: set[tuple[str, str]] = set()
    bindings: list[tuple[Path, str]] = []
    for acct in accounts:
        acct_id = acct.get('id')
        if not acct_id:
            continue
        try:
            bp = profile_dir_for(acct_id, root) / 't3-binding.json'
        except ValueError:
            continue
        if not bp.exists() or bp.is_symlink():
            continue
        try:
            info = json.loads(bp.read_text(encoding='utf-8'))
        except (OSError, ValueError):
            continue
        t3_raw = info.get('t3_dir')
        app_raw = info.get('app_data_dir')
        if not isinstance(t3_raw, str) or not isinstance(app_raw, str):
            continue
        try:
            safe_app = validate_single_component(app_raw, 'app-data-dir')
        except (SystemExit, ValueError):
            continue
        key = (t3_raw, safe_app)
        if key not in seen:
            seen.add(key)
            bindings.append((Path(t3_raw), safe_app))
    return bindings


def sync_all_t3_display_tokens(accounts: list[dict], active_account: dict | None, root: Path, fallback_t3: tuple[Path, str] | None = None) -> None:
    bindings = collect_t3_bindings(accounts, root)
    if fallback_t3 is not None:
        t3_fb, app_fb = fallback_t3
        if all((str(b[0]), b[1]) != (str(t3_fb), app_fb) for b in bindings):
            bindings.append((t3_fb, app_fb))
    for t3_dir, app_data_dir in bindings:
        if t3_dir.is_symlink() or not t3_dir.exists():
            continue
        if active_account is None:
            clear_t3_display_token(t3_dir, app_data_dir)
        else:
            ensure_profile_token(active_account, app_data_dir, root)
            sync_t3_display_token(profile_dir_for(active_account['id'], root), t3_dir, app_data_dir)


def _is_transient_probe_error(err: str) -> bool:
    if not err or err in UNUSABLE_ERRORS:
        return False
    return not err.startswith('upstream-')


def classify_provider_restriction(text: str) -> str | None:
    if not text:
        return None
    if TOS_DISABLED_RE.search(text):
        return 'upstream-tos-disabled'
    low = text.casefold()
    if 'validation_required' in low and (
        'cloudcode-pa.googleapis.com' in low
        or 'verify your account' in low
        or 'accounts.google.com/signin/continue' in low
    ):
        return 'verification-required'
    return None


def _extract_rpc_error_text(err_obj) -> str:
    if isinstance(err_obj, str):
        return err_obj
    if not isinstance(err_obj, dict):
        return ''
    parts: list[str] = []
    for k in ('message', 'code', 'details', 'data'):
        val = err_obj.get(k)
        if isinstance(val, str):
            parts.append(val)
        elif val is not None:
            try:
                parts.append(json.dumps(val))
            except (TypeError, ValueError):
                pass
    try:
        parts.append(json.dumps(err_obj))
    except (TypeError, ValueError):
        pass
    return '\n'.join(parts)


def find_conversation_db(profile: Path, app_data_dir: str, session_id: str) -> Path | None:
    if not session_id or not CONV_ID_RE.fullmatch(session_id) or session_id in ('.', '..'):
        return None
    safe_app_dir = validate_single_component(app_data_dir, 'app-data-dir')
    db_path = profile / safe_app_dir / 'conversations' / f'{session_id}.db'
    try:
        if not db_path.exists() or db_path.is_symlink():
            return None
    except OSError:
        return None
    return db_path


def _decode_db_cell(val) -> str:
    if isinstance(val, bytes):
        return val.decode('utf-8', errors='replace')
    if isinstance(val, str):
        return val
    return ''


def read_conv_db_baseline(db_path: Path | None) -> tuple[int, int]:
    if db_path is None or not db_path.exists() or db_path.is_symlink():
        return (0, 0)
    try:
        conn = sqlite3.connect(f'file:{db_path}?mode=ro', uri=True, timeout=0.5)
    except sqlite3.Error:
        return (0, 0)
    try:
        s_max = 0
        m_max = 0
        try:
            row = conn.execute('SELECT COALESCE(MAX(idx), 0) FROM steps').fetchone()
            s_max = int(row[0] or 0) if row else 0
        except sqlite3.Error:
            pass
        try:
            row = conn.execute('SELECT COALESCE(MAX(idx), 0) FROM gen_metadata').fetchone()
            m_max = int(row[0] or 0) if row else 0
        except sqlite3.Error:
            pass
        return (s_max, m_max)
    finally:
        conn.close()


def inspect_conv_db_restriction(db_path: Path | None, baseline: tuple[int, int]) -> tuple[str | None, bool]:
    """Inspect only provider error rows (steps.step_type=17 / error_details) above baseline.

    Never scans `gen_metadata` because `agy` stores full prompt/context protobufs there.
    """
    if db_path is None or not db_path.exists() or db_path.is_symlink():
        return (None, False)
    step_base, _meta_base = baseline
    saw_new = False
    try:
        conn = sqlite3.connect(f'file:{db_path}?mode=ro', uri=True, timeout=0.5)
    except sqlite3.Error:
        return (None, False)
    try:
        try:
            cols = {row[1] for row in conn.execute('PRAGMA table_info(steps)').fetchall()}
            select_cols = [c for c in ('error_details', 'step_payload', 'payload') if c in cols]
            if not select_cols:
                return (None, False)
            col_sql = ', '.join(select_cols)
            step_rows = conn.execute(
                f'SELECT {col_sql} FROM steps WHERE idx > ? AND (step_type = 17 OR error_details IS NOT NULL) ORDER BY idx DESC',
                (step_base,),
            ).fetchall()
            if step_rows:
                saw_new = True
            for row in step_rows:
                combined = '\n'.join(filter(None, (_decode_db_cell(cell) for cell in row)))
                kind = classify_provider_restriction(combined)
                if kind:
                    return (kind, True)
        except sqlite3.Error:
            pass
    finally:
        conn.close()
    return (None, saw_new)


def _valid_fraction(value) -> float | None:
    if isinstance(value, (int, float)) and not isinstance(value, bool):
        f = float(value)
        if math.isfinite(f) and 0.0 <= f <= 1.0:
            return f
    return None


def parse_usage_json(stdout: str, now: float) -> dict:
    try:
        payload = json.loads(stdout)
    except ValueError:
        return {'last_attempt_at': now, 'ok': False, 'last_error': 'invalid-json'}
    if not isinstance(payload, dict):
        return {'last_attempt_at': now, 'ok': False, 'last_error': 'unexpected-shape'}
    if payload.get('status') != 'SUCCESS':
        return {'last_attempt_at': now, 'ok': False, 'last_error': 'non-success-status'}

    cmd = payload.get('command')
    data = cmd.get('data') if isinstance(cmd, dict) else None
    groups = data.get('groups') if isinstance(data, dict) else None
    if not isinstance(groups, list):
        return {'last_attempt_at': now, 'ok': False, 'last_error': 'unexpected-shape'}

    parsed_groups = []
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
        group_name = str(group.get('name') or '')
        g_5h = None
        g_weekly = None
        g_r5 = 0.0
        g_rw = 0.0
        for bucket in buckets:
            if not isinstance(bucket, dict):
                continue
            window = bucket.get('window')
            frac = _valid_fraction(bucket.get('remaining_fraction'))
            reset = parse_iso_timestamp(bucket.get('reset_time'))
            if window == '5h' and frac is not None:
                g_5h = frac if g_5h is None else min(g_5h, frac)
                g_r5 = max(g_r5, reset)
            elif window == 'weekly' and frac is not None:
                g_weekly = frac if g_weekly is None else min(g_weekly, frac)
                g_rw = max(g_rw, reset)
        if g_5h is not None or g_weekly is not None:
            parsed_groups.append({
                'name': group_name,
                'five_hour': g_5h,
                'weekly': g_weekly,
                'reset_5h': g_r5,
                'reset_weekly': g_rw,
            })
            if g_5h is not None:
                five_hour = g_5h if five_hour is None else min(five_hour, g_5h)
                reset_5h = max(reset_5h, g_r5)
            if g_weekly is not None:
                weekly = g_weekly if weekly is None else min(weekly, g_weekly)
                reset_weekly = max(reset_weekly, g_rw)

    if not parsed_groups:
        return {'last_attempt_at': now, 'ok': False, 'last_error': 'missing-usage-buckets'}

    return {
        'last_ok_at': now,
        'last_attempt_at': now,
        'five_hour': five_hour,
        'weekly': weekly,
        'reset_5h': reset_5h,
        'reset_weekly': reset_weekly,
        'groups_json': json.dumps(parsed_groups),
        'ok': True,
        'last_error': '',
    }


def _child_pdeathsig_preexec():
    """On Linux, ensure child receives SIGTERM if parent supervisor dies (even on SIGKILL)."""
    if not sys.platform.startswith('linux'):
        return
    try:
        libc = ctypes.CDLL('libc.so.6', use_errno=True)
        PR_SET_PDEATHSIG = 1
        libc.prctl(PR_SET_PDEATHSIG, signal.SIGTERM)
    except OSError:
        pass


def _make_preexec(new_session: bool):
    def _preexec():
        if new_session:
            os.setsid()
        _child_pdeathsig_preexec()
    return _preexec


def _terminate_proc_group(proc: subprocess.Popen, grace: float = 1.5) -> None:
    if proc.poll() is not None:
        return
    try:
        pgid = os.getpgid(proc.pid)
        os.killpg(pgid, signal.SIGTERM)
    except OSError:
        try:
            proc.terminate()
        except OSError:
            pass
    try:
        proc.wait(timeout=grace)
        return
    except subprocess.TimeoutExpired:
        pass
    try:
        pgid = os.getpgid(proc.pid)
        os.killpg(pgid, signal.SIGKILL)
    except OSError:
        try:
            proc.kill()
        except OSError:
            pass
    try:
        proc.wait(timeout=1.0)
    except (OSError, subprocess.TimeoutExpired):
        pass


@contextmanager
def _isolated_agy_env(token_payload: dict, prefix: str = 'agy-probe-'):
    """Create a temporary isolated HOME + file-storage env for one-off `agy` CLI probes."""
    with tempfile.TemporaryDirectory(prefix=prefix) as tmp:
        usage_home = Path(tmp)
        os.chmod(usage_home, 0o700)
        usage_tok = usage_home / '.gemini/antigravity-cli/antigravity-oauth-token'
        private_json(usage_tok, token_payload)

        env = {k: v for k, v in os.environ.items() if k not in ('GEMINI_HOME', 'DBUS_SESSION_BUS_ADDRESS', 'AGY_POOL_MODE')}
        env['HOME'] = str(usage_home)
        env['USERPROFILE'] = str(usage_home)
        env['SSH_CONNECTION'] = env.get('SSH_CONNECTION') or '127.0.0.1 0 127.0.0.1 0'
        env['AGY_CLI_DISABLE_AUTO_UPDATE'] = 'true'
        env['AGY_ACP_FORCE_FILE_STORAGE'] = '1'
        yield usage_home, usage_tok, env


def _read_updated_token(tok_path: Path) -> dict | None:
    if not tok_path.exists():
        return None
    try:
        return json.loads(tok_path.read_text(encoding='utf-8'))
    except (OSError, ValueError):
        return None


def _run_isolated_cli_probe(
    token_payload: dict,
    agy_bin: Path,
    cmd_args: list[str],
    timeout: float,
    prefix: str,
) -> tuple[int | None, str, str, str | None, dict | None]:
    """Run an isolated `agy` CLI probe and return (rc, stdout, stderr, err_kind, updated_token)."""
    with _isolated_agy_env(token_payload, prefix=prefix) as (usage_home, usage_tok, env):
        proc = subprocess.Popen(
            [str(agy_bin), *cmd_args],
            env=env,
            cwd=str(usage_home),
            stdin=subprocess.DEVNULL,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            text=True,
            preexec_fn=_make_preexec(new_session=True),
        )
        try:
            stdout, stderr = proc.communicate(timeout=max(0.5, timeout))
        except subprocess.TimeoutExpired:
            _terminate_proc_group(proc, grace=0.5)
            return None, '', '', 'timeout', None
        except OSError:
            _terminate_proc_group(proc, grace=0.5)
            return None, '', '', 'spawn-error', None
        finally:
            for stream in (proc.stdout, proc.stderr):
                if stream is not None:
                    try:
                        stream.close()
                    except OSError:
                        pass
        return proc.returncode, stdout, stderr, None, _read_updated_token(usage_tok)


def run_isolated_usage_probe(token_payload: dict, agy_bin: Path, timeout: float) -> tuple[dict, dict | None]:
    """Run `agy usage --json` in a private temporary HOME; never mutates live ACP credentials."""
    now = time.time()
    rc, stdout, _stderr, err_kind, updated_token = _run_isolated_cli_probe(
        token_payload,
        agy_bin,
        ['usage', '--json'],
        timeout=timeout,
        prefix='agy-usage-',
    )
    if err_kind is not None:
        return {'last_attempt_at': now, 'ok': False, 'last_error': err_kind}, None
    if rc != 0:
        return {'last_attempt_at': now, 'ok': False, 'last_error': 'usage-failed'}, updated_token
    return parse_usage_json(stdout, now), updated_token


def run_isolated_prompt_probe(token_payload: dict, agy_bin: Path, timeout: float = CLI_PROBE_TIMEOUT) -> tuple[dict, dict | None]:
    """Run a tiny `agy -p hi` turn in an isolated HOME to test whether an account ban is lifted."""
    print_timeout = max(5, int(timeout))
    rc, stdout, stderr, err_kind, updated_token = _run_isolated_cli_probe(
        token_payload,
        agy_bin,
        ['-p', 'hi', '--output-format', 'json', '--disable-slash-commands', '--effort', 'low', '--print-timeout', f'{print_timeout}s'],
        timeout=timeout + 2.0,
        prefix='agy-bancheck-',
    )
    if err_kind is not None:
        return {'ok': False, 'status': err_kind, 'restriction': None, 'error': err_kind}, None

    json_data = None
    stripped = stdout.strip()
    if stripped:
        for candidate in (stripped, stripped.splitlines()[-1]):
            try:
                parsed = json.loads(candidate)
                if isinstance(parsed, dict):
                    json_data = parsed
                    break
            except ValueError:
                continue

    err_parts: list[str] = []
    if isinstance(json_data, dict) and json_data.get('error'):
        err_parts.append(str(json_data['error']))
    if stderr.strip():
        err_parts.append(stderr.strip())
    if rc != 0 or (isinstance(json_data, dict) and str(json_data.get('status') or '').upper() == 'ERROR'):
        if stdout.strip():
            err_parts.append(stdout.strip())

    restriction = classify_provider_restriction('\n'.join(err_parts))
    if restriction:
        return {'ok': False, 'status': restriction, 'restriction': restriction, 'error': restriction}, updated_token

    if (
        rc == 0
        and isinstance(json_data, dict)
        and str(json_data.get('status') or '').upper() != 'ERROR'
        and not json_data.get('error')
        and ('response' in json_data or 'status' in json_data)
    ):
        return {'ok': True, 'status': 'ok', 'restriction': None, 'error': ''}, updated_token

    err_summary = ''
    if isinstance(json_data, dict) and json_data.get('error'):
        err_summary = str(json_data['error']).splitlines()[0].strip()
    elif stderr.strip():
        err_summary = stderr.strip().splitlines()[0].strip()
    else:
        err_summary = f'exit-{rc}' if rc else 'invalid-response'
    return {'ok': False, 'status': 'prompt-failed', 'restriction': None, 'error': err_summary[:160]}, updated_token


class PoolState:
    def __init__(self, root: Path = ROOT, agy_bin: Path | None = None):
        self.root = Path(root)
        ensure_private_dir(self.root)
        self.agy_bin = resolve_agy_bin(agy_bin)
        self.accounts = load_accounts(self.root)
        self._init_db()

    def _init_db(self) -> None:
        with self.db() as db:
            db.execute('CREATE TABLE IF NOT EXISTS accounts (id TEXT PRIMARY KEY, until REAL DEFAULT 0, reason TEXT DEFAULT \'\')')
            db.execute('CREATE TABLE IF NOT EXISTS preferences (key TEXT PRIMARY KEY, value TEXT)')
            db.execute('CREATE TABLE IF NOT EXISTS events (at REAL, account TEXT, endpoint TEXT, outcome TEXT)')
            db.execute('''CREATE TABLE IF NOT EXISTS quota_cache (
                id TEXT PRIMARY KEY,
                last_ok_at REAL DEFAULT 0,
                last_attempt_at REAL DEFAULT 0,
                five_hour REAL,
                weekly REAL,
                reset_5h REAL DEFAULT 0,
                reset_weekly REAL DEFAULT 0,
                groups_json TEXT DEFAULT '[]',
                last_error TEXT DEFAULT '',
                consecutive_errors INTEGER DEFAULT 0
            )''')
            # Idempotent migration from legacy quota_cache columns (checked_at, ok, error).
            cols = {row[1] for row in db.execute('PRAGMA table_info(quota_cache)').fetchall()}
            migrations = {
                'last_ok_at': 'REAL DEFAULT 0',
                'last_attempt_at': 'REAL DEFAULT 0',
                'groups_json': "TEXT DEFAULT '[]'",
                'last_error': "TEXT DEFAULT ''",
                'consecutive_errors': 'INTEGER DEFAULT 0',
            }
            for col, ddl in migrations.items():
                if col not in cols:
                    db.execute(f'ALTER TABLE quota_cache ADD COLUMN {col} {ddl}')
            if 'checked_at' in cols and 'ok' in cols:
                db.execute(
                    'UPDATE quota_cache SET '
                    'last_ok_at = CASE WHEN ok = 1 AND last_ok_at = 0 THEN checked_at ELSE last_ok_at END, '
                    'last_attempt_at = CASE WHEN last_attempt_at = 0 THEN checked_at ELSE last_attempt_at END, '
                    "last_error = CASE WHEN last_error = '' AND error IS NOT NULL THEN error ELSE last_error END"
                )
        db_path = self.root / 'state.sqlite'
        if db_path.exists() and not db_path.is_symlink():
            os.chmod(db_path, 0o600)

    def db(self, timeout: float = 5.0) -> sqlite3.Connection:
        return sqlite3.connect(self.root / 'state.sqlite', timeout=max(0.5, timeout))

    def active_id(self) -> str | None:
        with self.db() as db:
            row = db.execute("SELECT value FROM preferences WHERE key='active'").fetchone()
            return row[0] if row else None

    def set_active(self, account: dict) -> None:
        with self.db() as db:
            db.execute("INSERT OR REPLACE INTO preferences VALUES ('active', ?)", (account['id'],))

    def selection_revision(self) -> int:
        with self.db() as db:
            row = db.execute("SELECT value FROM preferences WHERE key='selection_revision'").fetchone()
            if row and str(row[0]).isdigit():
                return int(row[0])
            return 0

    def bump_selection_revision(self) -> int:
        with self.db() as db:
            row = db.execute("SELECT value FROM preferences WHERE key='selection_revision'").fetchone()
            cur = int(row[0]) if (row and str(row[0]).isdigit()) else 0
            nxt = cur + 1
            db.execute("INSERT OR REPLACE INTO preferences VALUES ('selection_revision', ?)", (str(nxt),))
            return nxt

    def manual_pin_id(self) -> str | None:
        with self.db() as db:
            row = db.execute("SELECT value FROM preferences WHERE key='manual_pin'").fetchone()
            return row[0] if row else None

    def set_manual_pin(self, account_id: str) -> None:
        with self.db() as db:
            db.execute("INSERT OR REPLACE INTO preferences VALUES ('manual_pin', ?)", (account_id,))

    def clear_manual_pin(self) -> None:
        with self.db() as db:
            db.execute("DELETE FROM preferences WHERE key = 'manual_pin'")

    def reset_consecutive_errors(self, account_id: str) -> None:
        with self.db() as db:
            db.execute('UPDATE quota_cache SET consecutive_errors = 0 WHERE id = ?', (account_id,))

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
                'SELECT last_ok_at, last_attempt_at, five_hour, weekly, reset_5h, reset_weekly, groups_json, last_error, consecutive_errors '
                'FROM quota_cache WHERE id = ?',
                (account_id,),
            ).fetchone()
        if not row:
            return None
        return {
            'last_ok_at': row[0] or 0.0,
            'last_attempt_at': row[1] or 0.0,
            'five_hour': row[2],
            'weekly': row[3],
            'reset_5h': row[4] or 0.0,
            'reset_weekly': row[5] or 0.0,
            'groups_json': row[6] or '[]',
            'last_error': row[7] or '',
            'consecutive_errors': int(row[8] or 0),
            'ok': bool(row[0]) and not row[7],
        }

    def save_quota_result(
        self,
        account_id: str,
        result: dict,
        deadline: float | None = None,
        *,
        clear_verification: bool = False,
    ) -> bool:
        timeout = 5.0 if deadline is None else max(0.5, deadline - time.monotonic())
        with self.db(timeout=timeout) as db:
            existing = db.execute(
                'SELECT last_ok_at, five_hour, weekly, reset_5h, reset_weekly, groups_json, consecutive_errors FROM quota_cache WHERE id = ?',
                (account_id,),
            ).fetchone()
            cleared_verification = False
            if result.get('ok'):
                if clear_verification:
                    cleared_verification = db.execute(
                        "DELETE FROM accounts WHERE id = ? AND reason = 'verification-required'", (account_id,),
                    ).rowcount > 0
                five_h = result.get('five_hour')
                weekly = result.get('weekly')
                r5 = result.get('reset_5h', 0.0)
                rw = result.get('reset_weekly', 0.0)
                db.execute(
                    'INSERT OR REPLACE INTO quota_cache '
                    '(id, last_ok_at, last_attempt_at, five_hour, weekly, reset_5h, reset_weekly, groups_json, last_error, consecutive_errors) '
                    'VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)',
                    (
                        account_id,
                        result['last_ok_at'],
                        result['last_attempt_at'],
                        five_h,
                        weekly,
                        r5,
                        rw,
                        result.get('groups_json', '[]'),
                        '',
                        0,
                    ),
                )
                if (five_h is not None and five_h <= 0.0) or (weekly is not None and weekly <= 0.0):
                    exhaust_until = max(
                        r5 if (five_h is not None and five_h <= 0.0) else 0.0,
                        rw if (weekly is not None and weekly <= 0.0) else 0.0,
                        time.time() + 300,
                    )
                    db.execute(
                        'INSERT INTO accounts VALUES (?, ?, ?) ON CONFLICT(id) DO UPDATE '
                        "SET until = excluded.until, reason = excluded.reason WHERE accounts.reason = 'quota-exhausted'",
                        (account_id, exhaust_until, 'quota-exhausted'),
                    )
                else:
                    db.execute("DELETE FROM accounts WHERE id = ? AND reason = 'quota-exhausted'", (account_id,))
            else:
                # Preserve prior good reading, last_error history gets updated, consecutive_errors increments.
                prev_errors = int(existing[6] or 0) if existing else 0
                db.execute(
                    'INSERT OR REPLACE INTO quota_cache '
                    '(id, last_ok_at, last_attempt_at, five_hour, weekly, reset_5h, reset_weekly, groups_json, last_error, consecutive_errors) '
                    'VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)',
                    (
                        account_id,
                        existing[0] if existing else 0.0,
                        result.get('last_attempt_at', time.time()),
                        existing[1] if existing else None,
                        existing[2] if existing else None,
                        existing[3] if existing else 0.0,
                        existing[4] if existing else 0.0,
                        existing[5] if existing else '[]',
                        result.get('last_error', 'usage-failed'),
                        prev_errors + 1,
                    ),
                )

        return cleared_verification

    def probe_usage(
        self,
        account: dict,
        app_data_dir: str = 'antigravity-acp',
        force: bool = False,
        ttl: int = USAGE_CACHE_TTL,
        deadline: float | None = None,
        timeout: float = CLI_PROBE_TIMEOUT,
    ) -> dict:
        acct_id = validate_account_id(account['id'])
        eff_deadline = deadline if deadline is not None else (time.monotonic() + timeout)
        lock_path = self.root / 'locks' / f'{acct_id}.lock'
        try:
            with file_lock(lock_path, deadline=eff_deadline):
                cached = self.get_quota(acct_id)
                now = time.time()
                if not force and cached:
                    if cached['last_ok_at'] and not cached['last_error'] and (now - cached['last_ok_at']) < ttl:
                        return cached
                    if cached['last_error'] and cached['last_error'] not in UNUSABLE_ERRORS and (now - cached['last_attempt_at']) < FAILURE_CACHE_TTL:
                        return cached

                remaining = eff_deadline - time.monotonic()
                if remaining <= 0.25:
                    res = {'last_attempt_at': now, 'ok': False, 'last_error': 'timeout'}
                    self.save_quota_result(acct_id, res, deadline=eff_deadline)
                    return self.get_quota(acct_id) or res

                try:
                    token_path = ensure_profile_token(account, app_data_dir, self.root)
                except (OSError, ValueError):
                    res = {'last_attempt_at': now, 'ok': False, 'last_error': 'invalid-app-data-dir'}
                    self.save_quota_result(acct_id, res, deadline=eff_deadline)
                    return self.get_quota(acct_id) or res

                if token_path is None:
                    res = {'last_attempt_at': now, 'ok': False, 'last_error': 'missing-token'}
                    self.save_quota_result(acct_id, res, deadline=eff_deadline)
                    return self.get_quota(acct_id) or res

                try:
                    token_payload = json.loads(token_path.read_text(encoding='utf-8'))
                except (OSError, ValueError):
                    res = {'last_attempt_at': now, 'ok': False, 'last_error': 'invalid-token'}
                    self.save_quota_result(acct_id, res, deadline=eff_deadline)
                    return self.get_quota(acct_id) or res

                probe_timeout = min(timeout, max(0.5, eff_deadline - time.monotonic()))
                res, _updated = run_isolated_usage_probe(token_payload, self.agy_bin, probe_timeout)
                self.save_quota_result(acct_id, res, deadline=eff_deadline)
                return self.get_quota(acct_id) or res
        except TimeoutError:
            res = {'last_attempt_at': time.time(), 'ok': False, 'last_error': 'timeout'}
            return self.get_quota(acct_id) or res

    def probe_accounts_parallel(
        self,
        accounts: list[dict],
        app_data_dir: str = 'antigravity-acp',
        force: bool = False,
        total_budget: float = LAUNCH_TOTAL_BUDGET,
        per_probe_timeout: float = LAUNCH_PROBE_TIMEOUT,
    ) -> dict[str, dict]:
        if not accounts:
            return {}
        deadline = time.monotonic() + total_budget
        results: dict[str, dict] = {}
        executor = ThreadPoolExecutor(max_workers=min(4, len(accounts)))
        futures = {
            executor.submit(
                self.probe_usage,
                acct,
                app_data_dir,
                force,
                USAGE_CACHE_TTL,
                deadline,
                per_probe_timeout,
            ): acct['id']
            for acct in accounts
        }
        try:
            wait_cap = max(0.5, (deadline - time.monotonic()) + 0.5)
            end_at = time.monotonic() + wait_cap
            for fut, acct_id in futures.items():
                left = max(0.05, end_at - time.monotonic())
                try:
                    results[acct_id] = fut.result(timeout=left)
                except Exception:
                    results[acct_id] = self.get_quota(acct_id) or {'ok': False, 'last_error': 'timeout'}
        finally:
            executor.shutdown(wait=False, cancel_futures=True)
        return results

    def is_account_below_reserve(self, info: dict | None, now: float) -> bool:
        if not info or not info.get('last_ok_at'):
            return False
        if (now - info['last_ok_at']) > max(USAGE_CACHE_TTL * 3, 600):
            return False
        five_h = info.get('five_hour')
        wk = info.get('weekly')
        return (five_h is not None and five_h < MIN_REMAINING) or (wk is not None and wk < MIN_REMAINING)

    def is_healthy_replacement(self, acct: dict, info: dict | None, cooldown_until: float, now: float, app_data_dir: str) -> bool:
        if not acct.get('enabled', True) or cooldown_until > now:
            return False
        if not info or info.get('last_error') or not info.get('last_ok_at'):
            return False
        if (now - info['last_ok_at']) > max(USAGE_CACHE_TTL * 2, 300):
            return False
        five_h = info.get('five_hour')
        wk = info.get('weekly')
        if five_h is None or wk is None:
            return False
        if cooldown_until > 0 and info['last_ok_at'] <= cooldown_until:
            return False
        return five_h > MIN_REMAINING and wk > MIN_REMAINING

    def quarantine_account(
        self,
        account_id: str,
        reason: str,
        t3_dir: Path | None = None,
        app_data_dir: str = 'antigravity-acp',
        expected_epoch: int | None = None,
    ) -> tuple[bool, dict | None]:
        """Quarantine a ToS-disabled or verification-required account under pool.lock."""
        accounts = load_accounts(self.root)
        target = next((a for a in accounts if a['id'] == account_id), None)
        if target is None:
            return (False, None)
        cur_epoch = int(target.get('epoch', 0))
        if expected_epoch is not None and cur_epoch != expected_epoch:
            return (False, None)

        if reason == 'upstream-tos-disabled':
            if not target.get('enabled', True) and target.get('excludedReason') == reason and not target.get('needs_live_verify'):
                return (False, None)
            target['enabled'] = False
            target['excludedReason'] = reason
            target.pop('needs_live_verify', None)
            save_accounts(accounts, self.root)
            self.accounts = accounts
            self.clear_cooldown(account_id)
        else:
            if target.pop('needs_live_verify', None):
                save_accounts(accounts, self.root)
                self.accounts = accounts
            self.set_cooldown(account_id, time.time() + VERIFICATION_COOLDOWN_SECONDS, reason)

        self.record_event(account_id, 'pool:quarantine', reason)
        self.bump_selection_revision()

        if self.manual_pin_id() == account_id:
            self.clear_manual_pin()

        promoted: dict | None = None
        if self.active_id() == account_id:
            with self.db() as db:
                db.execute("DELETE FROM preferences WHERE key = 'active'")
            promoted = self.select_account(app_data_dir=app_data_dir, refresh_usage=False)
            fb = (t3_dir, app_data_dir) if t3_dir is not None else None
            sync_all_t3_display_tokens(self.accounts, promoted, self.root, fallback_t3=fb)
        return (True, promoted)

    def select_account(
        self,
        app_data_dir: str = 'antigravity-acp',
        refresh_usage: bool = True,
        expected_active: str | None = None,
        expected_revision: int | None = None,
    ) -> dict | None:
        enabled = [a for a in self.accounts if a.get('enabled', True)]
        if not enabled:
            return None

        if refresh_usage:
            self.probe_accounts_parallel(enabled, app_data_dir=app_data_dir, force=False)

        now = time.time()
        with self.db() as db:
            cooldowns = {r[0]: (r[1], r[2]) for r in db.execute('SELECT id, until, reason FROM accounts')}

        active_id = self.active_id()
        manual_pin = self.manual_pin_id()
        # Tiers:
        # 4 = verified healthy (both 5h & weekly > MIN_REMAINING), single transient grace on active, or unrefreshed manual pin
        # 3 = verified boundary/low-but-nonzero (not exhausted, > 0.0)
        # 2 = unknown / stale / repeated transient probe error
        scored: list[tuple[int, int, float, dict]] = []
        for acct in enabled:
            until, _reason = cooldowns.get(acct['id'], (0.0, ''))
            if until > now:
                continue
            info = self.get_quota(acct['id']) or {}
            err = info.get('last_error') or ''
            if err in UNUSABLE_ERRORS:
                continue
            try:
                if ensure_profile_token(acct, app_data_dir, self.root) is None:
                    continue
            except (OSError, ValueError):
                continue

            five_h = info.get('five_hour')
            wk = info.get('weekly')
            has_ok = bool(info.get('last_ok_at'))
            age = (now - info['last_ok_at']) if has_ok else float('inf')
            consec = int(info.get('consecutive_errors') or (1 if err else 0))
            is_active = 1 if acct['id'] == active_id else 0

            if has_ok and ((five_h is not None and five_h <= 0.0) or (wk is not None and wk <= 0.0)):
                if not err or age <= ROUTING_CACHE_MAX_AGE:
                    continue

            active_grace = (
                bool(is_active)
                and has_ok
                and _is_transient_probe_error(err)
                and consec <= ACTIVE_TRANSIENT_GRACE_ERRORS
                and age <= ACTIVE_TRANSIENT_GRACE_AGE
                and five_h is not None
                and wk is not None
                and five_h > MIN_REMAINING
                and wk > MIN_REMAINING
            )
            manual_pinned = (
                bool(is_active)
                and manual_pin == acct['id']
                and consec <= ACTIVE_TRANSIENT_GRACE_ERRORS
                and not (
                    has_ok
                    and not err
                    and age <= ROUTING_CACHE_MAX_AGE
                    and ((five_h is not None and five_h < MIN_REMAINING) or (wk is not None and wk < MIN_REMAINING))
                )
            )

            if (has_ok and not err and age <= ROUTING_CACHE_MAX_AGE) or active_grace:
                if (five_h is not None and five_h <= 0.0) or (wk is not None and wk <= 0.0):
                    continue
                if five_h is not None and wk is not None and five_h > MIN_REMAINING and wk > MIN_REMAINING:
                    tier = 4
                    score = min(five_h, wk)
                else:
                    tier = 3
                    vals = [v for v in (five_h, wk) if v is not None]
                    score = min(vals) if vals else 0.0
                scored.append((tier, is_active, score, acct))
            elif manual_pinned:
                vals = [v for v in (five_h, wk) if v is not None]
                score = min(vals) if vals else 0.5
                scored.append((4, 1, score, acct))
            else:
                scored.append((2, is_active, 0.0, acct))

        if not scored:
            return None

        scored.sort(key=lambda item: (item[0], item[1], item[2]), reverse=True)
        chosen = scored[0][3]
        cur_rev = self.selection_revision()
        can_commit = (
            (expected_active is None or active_id == expected_active)
            and (expected_revision is None or cur_rev == expected_revision)
        )
        if can_commit:
            if chosen['id'] != active_id:
                self.set_active(chosen)
                self.clear_manual_pin()
                self.bump_selection_revision()
                self.record_event(chosen['id'], 'acp:select', 'switched-account')
            else:
                if manual_pin == chosen['id']:
                    info_c = self.get_quota(chosen['id']) or {}
                    if (
                        info_c.get('last_ok_at')
                        and not info_c.get('last_error')
                        and (now - info_c['last_ok_at']) <= ROUTING_CACHE_MAX_AGE
                    ):
                        self.clear_manual_pin()
                self.record_event(chosen['id'], 'acp:select', 'active-account')
        return chosen

    def verify_restricted_account(
        self,
        account: dict,
        app_data_dir: str = 'antigravity-acp',
        timeout: float = CLI_PROBE_TIMEOUT,
        unlock_if_ok: bool = True,
        precomputed_usage: dict | None = None,
    ) -> dict:
        """Run isolated `agy usage --json` + `agy -p hi` to verify whether a restricted account works."""
        acct_id = validate_account_id(account['id'])
        expected_epoch = int(account.get('epoch', 0))
        try:
            token_path = ensure_profile_token(account, app_data_dir, self.root)
        except (OSError, ValueError):
            return {'outcome': 'inconclusive', 'error': 'invalid-app-data-dir', 'usage': {}, 'prompt': {'ok': False}}
        if token_path is None:
            return {'outcome': 'inconclusive', 'error': 'missing-token', 'usage': {}, 'prompt': {'ok': False}}
        try:
            token_payload = json.loads(token_path.read_text(encoding='utf-8'))
        except (OSError, ValueError):
            return {'outcome': 'inconclusive', 'error': 'invalid-token', 'usage': {}, 'prompt': {'ok': False}}

        if precomputed_usage is not None:
            usage_info = precomputed_usage
            prompt_res, _ = run_isolated_prompt_probe(token_payload, self.agy_bin, timeout=timeout)
        else:
            with ThreadPoolExecutor(max_workers=2) as pool_exec:
                f_usage = pool_exec.submit(run_isolated_usage_probe, token_payload, self.agy_bin, timeout)
                f_prompt = pool_exec.submit(run_isolated_prompt_probe, token_payload, self.agy_bin, timeout)
                usage_info, _ = f_usage.result()
                prompt_res, _ = f_prompt.result()

        with file_lock(self.root / 'pool.lock', deadline=time.monotonic() + 5.0):
            locked = PoolState(self.root, self.agy_bin)
            target = next((a for a in locked.accounts if a['id'] == acct_id), None)
            if target is None:
                return {'outcome': 'inconclusive', 'error': 'account-removed', 'usage': usage_info, 'prompt': prompt_res}
            if int(target.get('epoch', 0)) != expected_epoch:
                return {'outcome': 'inconclusive', 'error': 'epoch-changed', 'usage': usage_info, 'prompt': prompt_res}

            cleared_verification = False
            if usage_info:
                cleared_verification = locked.save_quota_result(
                    acct_id, usage_info, clear_verification=bool(prompt_res.get('ok') and unlock_if_ok),
                )
            saved_usage = locked.get_quota(acct_id) or usage_info

            restriction = prompt_res.get('restriction')
            if restriction in RESTRICTED_EXCLUDED_REASONS:
                locked.quarantine_account(
                    acct_id,
                    restriction,
                    app_data_dir=app_data_dir,
                    expected_epoch=expected_epoch,
                )
                return {
                    'outcome': 'still-restricted',
                    'restriction': restriction,
                    'usage': saved_usage,
                    'prompt': prompt_res,
                }

            was_restricted = (
                not target.get('enabled', True)
                or target.get('excludedReason') in RESTRICTED_EXCLUDED_REASONS
                or bool(target.get('needs_live_verify'))
                or cleared_verification
            )

            if prompt_res.get('ok') and usage_info.get('ok'):
                if unlock_if_ok and was_restricted:
                    target['enabled'] = True
                    target.pop('excludedReason', None)
                    target.pop('needs_live_verify', None)
                    target['epoch'] = int(target.get('epoch', 0)) + 1
                    save_accounts(locked.accounts, locked.root)
                    locked.reset_consecutive_errors(acct_id)
                    locked.bump_selection_revision()
                    locked.record_event(acct_id, 'pool:ban-released', 'verified-live-prompt')
                    if locked.active_id() is None:
                        promoted = locked.select_account(app_data_dir=app_data_dir, refresh_usage=False)
                        sync_all_t3_display_tokens(locked.accounts, promoted, locked.root)
                    return {'outcome': 'released', 'usage': saved_usage, 'prompt': prompt_res}
                return {'outcome': 'ok', 'usage': saved_usage, 'prompt': prompt_res}

            err = prompt_res.get('error') or usage_info.get('last_error') or 'unknown'
            return {'outcome': 'inconclusive', 'error': err, 'usage': saved_usage, 'prompt': prompt_res}


def _rpc_id_key(msg_id) -> tuple[str, str | int] | None:
    if isinstance(msg_id, bool) or not isinstance(msg_id, (str, int)):
        return None
    return (type(msg_id).__name__, msg_id)


def _write_nonblocking(fd: int, buf: bytearray) -> int:
    if not buf:
        return 0
    written = os.write(fd, buf)
    if written > 0:
        del buf[:written]
    return written


class AcpSupervisor:
    """Thin binary stdio forwarder that retires cleanly only at verified idle turn boundaries."""

    def __init__(
        self,
        root: Path,
        agy_bin: Path,
        args: list[str],
        account: dict,
        profile: Path,
        t3_dir: Path | None,
        app_data_dir: str,
        auto_retire: bool = AUTO_RETIRE_DEFAULT,
        settle_quiet: float = SETTLE_QUIET_SECONDS,
        initial_probe_stale: bool = False,
        launched_epoch: int | None = None,
    ):
        self.root = root
        self.agy_bin = agy_bin
        self.args = args
        self.account = account
        self.launched_epoch = int(account.get('epoch', 0)) if launched_epoch is None else launched_epoch
        self.profile = profile
        self.t3_dir = t3_dir
        self.app_data_dir = app_data_dir
        self.auto_retire = auto_retire
        self.settle_quiet = settle_quiet

        self.activity_gen = 0
        self.last_activity = time.monotonic()
        self.ambiguous = False
        self.client_requests: dict[tuple[str, str | int], str] = {}
        self.agent_requests: dict[tuple[str, str | int], str] = {}
        self.active_tools: set[tuple[str, str]] = set()
        self.current_session_id: str | None = None
        self.prompt_baselines: dict[tuple[str, str | int], tuple[str, tuple[int, int]]] = {}
        self.pending_restriction_check: tuple[str, tuple[int, int], str, bool] | None = None
        self.pending_post_turn_check = initial_probe_stale
        self.expedite_probe = False
        self.last_probe_at = 0.0 if initial_probe_stale else time.monotonic()

        self.probe_lock = threading.Lock()
        self.probe_running = False
        self.retirement_plan: tuple[int, str | None, dict | None, bool] | None = None  # (gen, repl_id, repl_acct, force_quarantine)

        self.stdin_eof = False
        self.stdout_eof = False
        self.stderr_eof = False
        self.stdin_line_buf = bytearray()
        self.stdout_line_buf = bytearray()
        self.to_child_buf = bytearray()
        self.to_t3_buf = bytearray()
        self.to_err_buf = bytearray()

        self.signal_received: int | None = None
        self.retired = False

    def _inspect_t3_line(self, raw_line: bytes) -> None:
        line = raw_line.strip()
        if not line:
            return
        try:
            msg = json.loads(line.decode('utf-8'))
        except (UnicodeError, ValueError):
            self.ambiguous = True
            return
        if not isinstance(msg, dict):
            self.ambiguous = True
            return

        key = _rpc_id_key(msg.get('id'))
        method = msg.get('method')
        if isinstance(method, str) and key is not None:
            self.client_requests[key] = method
            # New request cancels any stale retirement plan.
            self.retirement_plan = None
            if method == 'session/prompt':
                params = msg.get('params')
                sid = str(params.get('sessionId') or '') if isinstance(params, dict) else ''
                if sid:
                    self.current_session_id = sid
                    db_path = find_conversation_db(self.profile, self.app_data_dir, sid)
                    self.prompt_baselines[key] = (sid, read_conv_db_baseline(db_path))
        elif key is not None and ('result' in msg or 'error' in msg):
            self.agent_requests.pop(key, None)

    def _inspect_agy_line(self, raw_line: bytes) -> None:
        line = raw_line.strip()
        if not line:
            return
        try:
            msg = json.loads(line.decode('utf-8'))
        except (UnicodeError, ValueError):
            self.ambiguous = True
            return
        if not isinstance(msg, dict):
            self.ambiguous = True
            return

        key = _rpc_id_key(msg.get('id'))
        method = msg.get('method')
        if isinstance(method, str) and key is not None:
            self.agent_requests[key] = method
            return
        if key is not None and ('result' in msg or 'error' in msg):
            req_method = self.client_requests.pop(key, None)
            baseline_entry = self.prompt_baselines.pop(key, None)
            if req_method == 'session/prompt':
                self.pending_post_turn_check = True
                result = msg.get('result')
                is_refusal = isinstance(result, dict) and result.get('stopReason') == 'refusal'
                has_error = 'error' in msg
                if is_refusal or has_error:
                    self.expedite_probe = True
                rpc_err_text = _extract_rpc_error_text(msg.get('error')) if has_error else ''
                sid, base = baseline_entry if baseline_entry else (self.current_session_id or '', (0, 0))
                self.pending_restriction_check = (sid, base, rpc_err_text, has_error or is_refusal)
            return

        if method == 'session/update':
            params = msg.get('params')
            if not isinstance(params, dict):
                return
            sid = str(params.get('sessionId') or '')
            upd = params.get('update')
            if not isinstance(upd, dict):
                return
            kind = upd.get('sessionUpdate')
            if kind in ('tool_call', 'tool_call_update'):
                tc_id = upd.get('toolCallId')
                if isinstance(tc_id, str) and tc_id:
                    status = str(upd.get('status') or '')
                    if status in ('completed', 'failed', 'cancelled'):
                        self.active_tools.discard((sid, tc_id))
                    else:
                        self.active_tools.add((sid, tc_id))
            elif kind == 'agent_message_chunk':
                content = upd.get('content')
                if isinstance(content, dict):
                    txt = content.get('text')
                    if isinstance(txt, str) and QUOTA_TEXT_HINT_RE.search(txt):
                        self.expedite_probe = True

    def _consume_lines(self, buf: bytearray, inspector) -> None:
        while True:
            nl = buf.find(b'\n')
            if nl < 0:
                break
            line = bytes(buf[:nl + 1])
            del buf[:nl + 1]
            inspector(line)

    def _is_idle_clean(self) -> bool:
        return (
            not self.ambiguous
            and not self.client_requests
            and not self.agent_requests
            and not self.active_tools
            and not self.stdin_line_buf
            and not self.stdout_line_buf
            and not self.to_child_buf
            and not self.to_t3_buf
        )

    def _find_replacement_sequentially(self, state: PoolState) -> dict | None:
        others = [a for a in state.accounts if a.get('enabled', True) and a['id'] != self.account['id']]
        if not others:
            state.record_event(self.account['id'], 'acp:retire-probe', 'no-other-accounts')
            return None

        now = time.time()
        with state.db() as db:
            cooldowns = {r[0]: r[1] for r in db.execute('SELECT id, until FROM accounts')}

        # Pass 1: use cached healthy replacement first (zero subprocesses).
        cached_healthy: list[tuple[float, dict]] = []
        for cand in others:
            info = state.get_quota(cand['id'])
            if state.is_healthy_replacement(cand, info, cooldowns.get(cand['id'], 0.0), now, self.app_data_dir):
                cached_healthy.append((min(info['five_hour'], info['weekly']), cand))
        if cached_healthy:
            cached_healthy.sort(key=lambda item: item[0], reverse=True)
            return cached_healthy[0][1]

        # Pass 2: probe candidates sequentially under one shared deadline, stopping at the first healthy one.
        deadline = time.monotonic() + LAUNCH_TOTAL_BUDGET
        for cand in others:
            if time.monotonic() >= deadline - 0.1:
                break
            cd_until = cooldowns.get(cand['id'], 0.0)
            if cd_until > time.time():
                continue
            info = state.probe_usage(
                cand,
                app_data_dir=self.app_data_dir,
                force=False,
                deadline=deadline,
                timeout=LAUNCH_PROBE_TIMEOUT,
            )
            with state.db() as db:
                row = db.execute('SELECT until FROM accounts WHERE id = ?', (cand['id'],)).fetchone()
                cd_until = row[0] if row else 0.0
            if state.is_healthy_replacement(cand, info, cd_until, time.time(), self.app_data_dir):
                return cand

        state.record_event(self.account['id'], 'acp:retire-probe', 'no-healthy-replacement')
        return None

    def _start_background_probe(
        self,
        gen: int,
        run_quota: bool = True,
        force_current: bool = True,
        restriction_check: tuple[str, tuple[int, int], str, bool] | None = None,
    ) -> None:
        with self.probe_lock:
            if self.probe_running:
                return
            self.probe_running = True
        if run_quota:
            self.last_probe_at = time.monotonic()

        def worker():
            try:
                state = PoolState(self.root, self.agy_bin)

                # Step 1: check provider-authored error provenance (never chat text) even without probing quota.
                if restriction_check is not None:
                    sid, base, rpc_err_text, retry_db = restriction_check
                    kind = classify_provider_restriction(rpc_err_text)
                    if kind is None and sid:
                        db_path = find_conversation_db(self.profile, self.app_data_dir, sid)
                        kind, saw_new = inspect_conv_db_restriction(db_path, base)
                        if kind is None and retry_db and db_path is not None and not saw_new:
                            time.sleep(0.12)
                            kind, _ = inspect_conv_db_restriction(db_path, base)

                    if kind in ('upstream-tos-disabled', 'verification-required'):
                        with file_lock(self.root / 'pool.lock', deadline=time.monotonic() + 5.0):
                            locked_state = PoolState(self.root, self.agy_bin)
                            applied, promoted = locked_state.quarantine_account(
                                self.account['id'],
                                kind,
                                t3_dir=self.t3_dir,
                                app_data_dir=self.app_data_dir,
                                expected_epoch=self.launched_epoch,
                            )
                        if applied:
                            if promoted is None:
                                best = self._find_replacement_sequentially(PoolState(self.root, self.agy_bin))
                                if best is not None:
                                    with file_lock(self.root / 'pool.lock', deadline=time.monotonic() + 2.0):
                                        locked2 = PoolState(self.root, self.agy_bin)
                                        if locked2.active_id() in (None, self.account['id']):
                                            locked2.set_active(best)
                                            locked2.clear_manual_pin()
                                            locked2.bump_selection_revision()
                                            fb = (self.t3_dir, self.app_data_dir) if self.t3_dir is not None else None
                                            sync_all_t3_display_tokens(locked2.accounts, best, self.root, fallback_t3=fb)
                                            promoted = best
                            if self.auto_retire:
                                with self.probe_lock:
                                    self.retirement_plan = (gen, promoted['id'] if promoted else None, promoted, True)
                            return

                if not run_quota:
                    return

                cur_acct = next((a for a in state.accounts if a['id'] == self.account['id']), self.account)
                if not cur_acct.get('enabled', True):
                    return
                cur_deadline = time.monotonic() + LAUNCH_PROBE_TIMEOUT + 2.0
                cur_info = state.probe_usage(
                    cur_acct,
                    app_data_dir=self.app_data_dir,
                    force=force_current,
                    deadline=cur_deadline,
                    timeout=LAUNCH_PROBE_TIMEOUT,
                )
                now = time.time()
                if not state.is_account_below_reserve(cur_info, now):
                    return

                state.record_event(self.account['id'], 'acp:retire-probe', 'below-reserve')
                # Current account is below reserve (< 10%); give replacement search its own full budget sequentially.
                best = self._find_replacement_sequentially(state)
                if best is None:
                    return
                with self.probe_lock:
                    self.retirement_plan = (gen, best['id'], best, False)
            except Exception as exc:
                try:
                    PoolState(self.root, self.agy_bin).record_event(self.account['id'], 'acp:retire-probe', f'error:{type(exc).__name__}')
                except Exception:
                    pass
            finally:
                with self.probe_lock:
                    self.probe_running = False

        t = threading.Thread(target=worker, daemon=True)
        t.start()

    def _try_commit_retirement(self, stdin_fd: int, child: subprocess.Popen) -> bool:
        if not self.auto_retire or not self._is_idle_clean():
            return False
        if time.monotonic() - self.last_activity < self.settle_quiet:
            return False
        with self.probe_lock:
            plan = self.retirement_plan
        if plan is None or plan[0] != self.activity_gen:
            return False

        # Last-instant check: if T3 already wrote bytes onto stdin, abort retirement immediately!
        if not self.stdin_eof:
            try:
                chunk = os.read(stdin_fd, 65536)
                if chunk:
                    self.activity_gen += 1
                    self.last_activity = time.monotonic()
                    self.retirement_plan = None
                    self.to_child_buf.extend(chunk)
                    self.stdin_line_buf.extend(chunk)
                    self._consume_lines(self.stdin_line_buf, self._inspect_t3_line)
                    return False
                self.stdin_eof = True
            except BlockingIOError:
                pass
            except OSError:
                self.stdin_eof = True

        # Re-verify replacement under short global lock before committing switch.
        replacement = plan[2]
        force_quarantine = plan[3]
        try:
            with file_lock(self.root / 'pool.lock', deadline=time.monotonic() + 2.0):
                state = PoolState(self.root, self.agy_bin)
                if replacement is not None:
                    fresh = next((a for a in state.accounts if a['id'] == replacement['id']), None)
                    if fresh is None or not fresh.get('enabled', True):
                        if not force_quarantine:
                            self.retirement_plan = None
                            return False
                        fresh = None
                    else:
                        with state.db() as db:
                            row = db.execute('SELECT until FROM accounts WHERE id = ?', (fresh['id'],)).fetchone()
                            cooldown_until = row[0] if row else 0.0
                        info = state.get_quota(fresh['id'])
                        if not state.is_healthy_replacement(fresh, info, cooldown_until, time.time(), self.app_data_dir):
                            if not force_quarantine:
                                self.retirement_plan = None
                                return False
                            fresh = None
                    if fresh is not None:
                        cur_active = state.active_id()
                        if cur_active in (None, self.account['id']):
                            state.set_active(fresh)
                            state.clear_manual_pin()
                            state.bump_selection_revision()
                            state.record_event(fresh['id'], 'acp:retire', 'switched-account')
                            fb = (self.t3_dir, self.app_data_dir) if self.t3_dir is not None else None
                            sync_all_t3_display_tokens(state.accounts, fresh, self.root, fallback_t3=fb)
                        else:
                            state.record_event(cur_active, 'acp:retire', 'kept-newer-active')
                elif force_quarantine:
                    state.record_event(self.account['id'], 'acp:retire', 'quarantined-no-replacement')
        except TimeoutError:
            if not force_quarantine:
                return False

        self.retired = True
        try:
            if child.stdin:
                child.stdin.close()
        except OSError:
            pass
        _terminate_proc_group(child, grace=1.5)
        return True

    def run(self) -> int:
        env = dict(os.environ, GEMINI_HOME=str(self.profile))
        env.pop('AGY_POOL_MODE', None)
        env['SSH_CONNECTION'] = env.get('SSH_CONNECTION') or '127.0.0.1 0 127.0.0.1 0'
        env['AGY_ACP_FORCE_FILE_STORAGE'] = '1'
        child = subprocess.Popen(
            [str(self.agy_bin), *self.args],
            env=env,
            stdin=subprocess.PIPE,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            bufsize=0,
            preexec_fn=_make_preexec(new_session=True),
        )
        assert child.stdin and child.stdout and child.stderr

        stdin_fd = sys.stdin.fileno()
        stdout_fd = sys.stdout.fileno()
        stderr_fd = sys.stderr.fileno()
        c_in_fd = child.stdin.fileno()
        c_out_fd = child.stdout.fileno()
        c_err_fd = child.stderr.fileno()

        for fd in (stdin_fd, stdout_fd, stderr_fd, c_in_fd, c_out_fd, c_err_fd):
            try:
                os.set_blocking(fd, False)
            except OSError:
                pass

        def on_sig(signum, _frame):
            self.signal_received = signum
            try:
                os.killpg(os.getpgid(child.pid), signum)
            except OSError:
                pass

        prev_term = signal.signal(signal.SIGTERM, on_sig)
        prev_int = signal.signal(signal.SIGINT, on_sig)

        HIGH_WATER = 4 * 1024 * 1024
        sel = selectors.DefaultSelector()
        try:
            while True:
                # Clear stale keys by re-registering active descriptors cleanly.
                for key in list(sel.get_map().values()):
                    sel.unregister(key.fileobj)

                if not self.stdin_eof and len(self.to_child_buf) < HIGH_WATER:
                    sel.register(stdin_fd, selectors.EVENT_READ, 'stdin')
                if not self.stdout_eof and len(self.to_t3_buf) < HIGH_WATER:
                    sel.register(c_out_fd, selectors.EVENT_READ, 'c_out')
                if not self.stderr_eof and len(self.to_err_buf) < HIGH_WATER:
                    sel.register(c_err_fd, selectors.EVENT_READ, 'c_err')
                if self.to_child_buf and child.poll() is None:
                    sel.register(c_in_fd, selectors.EVENT_WRITE, 'c_in')
                if self.to_t3_buf:
                    sel.register(stdout_fd, selectors.EVENT_WRITE, 'stdout')
                if self.to_err_buf:
                    sel.register(stderr_fd, selectors.EVENT_WRITE, 'stderr')

                if self.pending_post_turn_check and not self.probe_running and self._is_idle_clean():
                    now_m = time.monotonic()
                    restr = self.pending_restriction_check
                    self.pending_restriction_check = None
                    self.pending_post_turn_check = False
                    expedited = self.expedite_probe
                    self.expedite_probe = False

                    run_quota = False
                    if self.auto_retire:
                        if expedited:
                            exp_min = 0.0 if RETIRE_PROBE_DEBOUNCE == 0.0 else EXPEDITED_PROBE_MIN_INTERVAL
                            if (now_m - self.last_probe_at) >= exp_min:
                                if exp_min > 0.0:
                                    cached = PoolState(self.root, self.agy_bin).get_quota(self.account['id']) or {}
                                    if (time.time() - cached.get('last_attempt_at', 0.0)) >= exp_min:
                                        run_quota = True
                                else:
                                    run_quota = True
                        elif (now_m - self.last_probe_at) >= RETIRE_PROBE_DEBOUNCE:
                            run_quota = True

                    if restr is not None or run_quota:
                        self._start_background_probe(
                            self.activity_gen,
                            run_quota=run_quota,
                            force_current=run_quota,
                            restriction_check=restr,
                        )

                if self._try_commit_retirement(stdin_fd, child):
                    return 0

                if self.stdout_eof and self.stderr_eof and not self.to_t3_buf and not self.to_err_buf:
                    break
                if child.poll() is not None and self.stdout_eof and self.stderr_eof and not self.to_t3_buf and not self.to_err_buf:
                    break

                events = sel.select(timeout=0.2)
                for key, _mask in events:
                    tag = key.data
                    if tag == 'stdin':
                        try:
                            data = os.read(stdin_fd, 65536)
                        except BlockingIOError:
                            continue
                        except OSError:
                            data = b''
                        if not data:
                            self.stdin_eof = True
                            if not self.to_child_buf:
                                try:
                                    child.stdin.close()
                                except OSError:
                                    pass
                        else:
                            self.activity_gen += 1
                            self.last_activity = time.monotonic()
                            self.retirement_plan = None
                            self.to_child_buf.extend(data)
                            self.stdin_line_buf.extend(data)
                            self._consume_lines(self.stdin_line_buf, self._inspect_t3_line)
                    elif tag == 'c_out':
                        try:
                            data = os.read(c_out_fd, 65536)
                        except BlockingIOError:
                            continue
                        except OSError:
                            data = b''
                        if not data:
                            self.stdout_eof = True
                        else:
                            self.activity_gen += 1
                            self.last_activity = time.monotonic()
                            self.to_t3_buf.extend(data)
                            self.stdout_line_buf.extend(data)
                            self._consume_lines(self.stdout_line_buf, self._inspect_agy_line)
                    elif tag == 'c_err':
                        try:
                            data = os.read(c_err_fd, 65536)
                        except BlockingIOError:
                            continue
                        except OSError:
                            data = b''
                        if not data:
                            self.stderr_eof = True
                        else:
                            self.to_err_buf.extend(data)
                    elif tag == 'c_in':
                        try:
                            _write_nonblocking(c_in_fd, self.to_child_buf)
                            if self.stdin_eof and not self.to_child_buf:
                                child.stdin.close()
                        except BlockingIOError:
                            pass
                        except OSError:
                            self.to_child_buf.clear()
                    elif tag == 'stdout':
                        try:
                            _write_nonblocking(stdout_fd, self.to_t3_buf)
                        except BlockingIOError:
                            pass
                        except OSError:
                            self.to_t3_buf.clear()
                    elif tag == 'stderr':
                        try:
                            _write_nonblocking(stderr_fd, self.to_err_buf)
                        except BlockingIOError:
                            pass
                        except OSError:
                            self.to_err_buf.clear()

            rc = child.wait(timeout=5)
            return rc if rc is not None else 0
        finally:
            sel.close()
            signal.signal(signal.SIGTERM, prev_term)
            signal.signal(signal.SIGINT, prev_int)
            if child.poll() is None:
                _terminate_proc_group(child, grace=1.0)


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

    state = PoolState(root, resolved_agy)
    if not state.accounts:
        raise SystemExit('No accounts enrolled. Run `agy-pool add`.')

    enabled = [a for a in state.accounts if a.get('enabled', True)]
    expected_active = state.active_id()
    expected_revision = state.selection_revision()
    blocking_probe = os.environ.get('AGY_POOL_BLOCKING_LAUNCH_PROBE', '0') == '1' or BLOCKING_LAUNCH_PROBE
    # Fast cache-first startup: only block on launch probes if forced, or no enabled account has cached quota.
    has_any_cache = any((state.get_quota(a['id']) or {}).get('last_ok_at') for a in enabled)
    if blocking_probe or not has_any_cache:
        state.probe_accounts_parallel(enabled, app_data_dir=app_data_dir, force=False)

    with file_lock(root / 'pool.lock', deadline=time.monotonic() + 5.0):
        state = PoolState(root, resolved_agy)
        cur_rev = state.selection_revision()
        if cur_rev != expected_revision:
            # Explicit selection/quarantine changed while probing; honour the newer preference first.
            account = state.select_account(
                app_data_dir=app_data_dir,
                refresh_usage=False,
                expected_active=state.active_id(),
                expected_revision=cur_rev,
            )
        else:
            account = state.select_account(
                app_data_dir=app_data_dir,
                refresh_usage=False,
                expected_active=expected_active,
                expected_revision=expected_revision,
            )
        if account is None:
            raise SystemExit('All enrolled Antigravity accounts are currently exhausted, cooling down, or missing tokens. Run `agy-pool status`.')

        acct_info = state.get_quota(account['id']) or {}
        initial_probe_stale = not acct_info.get('last_ok_at') or (time.time() - acct_info['last_ok_at']) >= USAGE_CACHE_TTL
        launched_epoch = int(account.get('epoch', 0))

        profile = profile_dir_for(account['id'], root)
        token_path = ensure_profile_token(account, app_data_dir, root)
        if token_path is None:
            raise SystemExit(f"Account {account.get('email', account['id'])} has no usable native token.")

        if t3_dir is not None:
            link_shared_t3_dirs(profile, t3_dir, app_data_dir)
            sync_t3_display_token(profile, t3_dir, app_data_dir)

    rewritten = replace_gemini_dir_arg(args, profile)
    if not AUTO_RETIRE_DEFAULT:
        os.environ['GEMINI_HOME'] = str(profile)
        os.environ.pop('AGY_POOL_MODE', None)
        os.environ['SSH_CONNECTION'] = os.environ.get('SSH_CONNECTION') or '127.0.0.1 0 127.0.0.1 0'
        os.environ['AGY_ACP_FORCE_FILE_STORAGE'] = '1'
        os.execv(str(resolved_agy), [str(resolved_agy), *rewritten])
        return 0

    supervisor = AcpSupervisor(
        root=root,
        agy_bin=resolved_agy,
        args=rewritten,
        account=account,
        profile=profile,
        t3_dir=t3_dir,
        app_data_dir=app_data_dir,
        auto_retire=True,
        initial_probe_stale=initial_probe_stale,
        launched_epoch=launched_epoch,
    )
    return supervisor.run()


def format_pct(fraction: float | None) -> str:
    if fraction is None:
        return '?'
    return f'{fraction * 100:.1f}%'


def _print_account_status_line(
    index: int,
    acct: dict,
    active_id: str | None,
    info: dict,
    cooldown: tuple[float, str],
    now: float,
    state: PoolState,
    ban_res: dict | None = None,
) -> None:
    email = acct.get('email') or acct['id']
    marker = ' (active)' if acct['id'] == active_id else ''
    if ban_res is not None:
        u = ban_res.get('usage') or {}
        q_str = f"[5h: {format_pct(u.get('five_hour'))}, weekly: {format_pct(u.get('weekly'))}]"
        outcome = ban_res.get('outcome')
        if outcome in ('released', 'ok') and cooldown[0] > now:
            verified = 'ban released' if outcome == 'released' else 'live-verified'
            wait_s = max(1, int(cooldown[0] - now))
            print(f'Account {index} — {email}{marker}: {verified}; cooldown ({cooldown[1]}, retry in {wait_s}s) {q_str}')
        elif outcome == 'released':
            below = ' (below reserve)' if state.is_account_below_reserve(u, now) else ''
            print(f'Account {index} — {email}{marker}: ban released! eligible{below} {q_str}')
        elif outcome == 'ok':
            below = ' (below reserve)' if state.is_account_below_reserve(u, now) else ''
            print(f'Account {index} — {email}{marker}: eligible{below} (live-verified) {q_str}')
        elif outcome == 'still-restricted':
            usage_part = f'; usage showed {q_str}' if u.get('last_ok_at') else ''
            print(f"Account {index} — {email}{marker}: still banned ({ban_res.get('restriction')}{usage_part})")
        else:
            suffix = '; keeping excluded' if not acct.get('enabled', True) else ''
            print(f"Account {index} — {email}{marker}: ban check inconclusive ({ban_res.get('error') or 'unknown'}{suffix})")
        return

    if not acct.get('enabled', True):
        reason = acct.get('excludedReason') or 'account restricted or disabled'
        print(f'Account {index} — {email}{marker}: excluded ({reason})')
        return

    until, reason = cooldown
    has_ok = bool(info.get('last_ok_at'))
    err = info.get('last_error', '')
    q5 = format_pct(info.get('five_hour'))
    qw = format_pct(info.get('weekly'))

    if until > now:
        wait_s = max(1, int(until - now))
        suffix = f' [5h: {q5}, weekly: {qw}]' if has_ok else ''
        print(f'Account {index} — {email}{marker}: cooldown ({reason}, retry in {wait_s}s){suffix}')
    elif has_ok and not err:
        below = ' (below reserve)' if state.is_account_below_reserve(info, now) else ''
        print(f'Account {index} — {email}{marker}: eligible{below} [5h: {q5}, weekly: {qw}]')
    elif has_ok and err:
        print(f'Account {index} — {email}{marker}: last good [5h: {q5}, weekly: {qw}] (latest probe: {err})')
    else:
        print(f'Account {index} — {email}{marker}: ready (quota probe: {err or "not checked"})')


def cmd_status(root: Path, agy_bin: Path | None, args: list[str] | None = None) -> int:
    raw_args = list(args or [])
    cached_only = False
    banned_only = False
    force_live = False
    selectors: list[str] = []
    usage_msg = 'Usage: agy-pool status [index|email|id] [--cached|--banned|--live]'
    for arg in raw_args:
        if arg == '--cached':
            cached_only = True
        elif arg == '--banned':
            banned_only = True
        elif arg == '--live':
            force_live = True
        elif arg.startswith('-'):
            raise SystemExit(usage_msg)
        else:
            selectors.append(arg)
    if len(selectors) > 1:
        raise SystemExit(usage_msg)
    if cached_only and (banned_only or force_live):
        raise SystemExit('Cannot combine --cached with --banned or --live.')
    if banned_only and selectors:
        raise SystemExit('Cannot combine --banned with an account selector.')

    state = PoolState(root, agy_bin)
    with state.db() as db:
        cooldowns = {r[0]: (r[1], r[2]) for r in db.execute('SELECT id, until, reason FROM accounts')}

    indexed = list(enumerate(state.accounts, 1))
    if selectors:
        match = _resolve_account_selector(state.accounts, selectors[0])
        if match is None:
            raise SystemExit(f'Account not found: {selectors[0]}')
        targets = [(i, a) for i, a in indexed if a['id'] == match['id']]
    elif banned_only:
        targets = [
            (i, a) for i, a in indexed
            if _account_needs_ban_probe(a, cooldowns.get(a['id'], (0.0, ''))[1], force_live=False)
        ]
        if not targets:
            print('No banned or restricted accounts found.')
            return 0
    else:
        targets = indexed

    ban_results: dict[str, dict] = {}
    if not cached_only:
        ban_targets: list[dict] = []
        usage_targets: list[dict] = []
        for _i, acct in targets:
            cd_reason = cooldowns.get(acct['id'], (0.0, ''))[1]
            if _account_needs_ban_probe(acct, cd_reason, force_live=force_live):
                ban_targets.append(acct)
            elif acct.get('enabled', True):
                usage_targets.append(acct)

        if usage_targets:
            state.probe_accounts_parallel(usage_targets, force=True, total_budget=CLI_PROBE_TIMEOUT, per_probe_timeout=CLI_PROBE_TIMEOUT)

        if ban_targets:
            with ThreadPoolExecutor(max_workers=min(3, len(ban_targets))) as pool_exec:
                futs = {
                    pool_exec.submit(state.verify_restricted_account, acct, 'antigravity-acp', CLI_PROBE_TIMEOUT, True): acct['id']
                    for acct in ban_targets
                }
                for fut, acct_id in futs.items():
                    try:
                        ban_results[acct_id] = fut.result()
                    except Exception as exc:
                        ban_results[acct_id] = {'outcome': 'inconclusive', 'error': str(exc), 'usage': {}}

    if not (cached_only or banned_only or selectors or force_live):
        # Re-read preferences after probes so a concurrent manual selection is scored as active.
        with file_lock(root / 'pool.lock', deadline=time.monotonic() + 5.0):
            refreshed_state = PoolState(root, agy_bin)
            previous = refreshed_state.active_id()
            chosen = refreshed_state.select_account(refresh_usage=False)
            if chosen is None and previous is not None:
                with refreshed_state.db() as db:
                    db.execute("DELETE FROM preferences WHERE key = 'active'")
                refreshed_state.clear_manual_pin()
                refreshed_state.bump_selection_revision()
            if (chosen['id'] if chosen else None) != previous:
                sync_all_t3_display_tokens(refreshed_state.accounts, chosen, root)
    else:
        refreshed_state = PoolState(root, agy_bin) if not cached_only else state
    with refreshed_state.db() as db:
        refreshed_cooldowns = {r[0]: (r[1], r[2]) for r in db.execute('SELECT id, until, reason FROM accounts')}
    active = refreshed_state.active_id()
    now = time.time()

    for index, orig_acct in targets:
        acct = next((a for a in refreshed_state.accounts if a['id'] == orig_acct['id']), orig_acct)
        info = refreshed_state.get_quota(acct['id']) or {}
        _print_account_status_line(
            index,
            acct,
            active,
            info,
            refreshed_cooldowns.get(acct['id'], (0.0, '')),
            now,
            refreshed_state,
            ban_res=ban_results.get(acct['id']),
        )
    return 0


def cmd_add(root: Path = ROOT, agy_bin: Path | None = None) -> int:
    ensure_private_dir(root)
    resolved_agy = resolve_agy_bin(agy_bin)
    ensure_private_dir(root / 'sign-ins')
    sign_in_dir = Path(tempfile.mkdtemp(prefix='signin-', dir=str(root / 'sign-ins')))
    os.chmod(sign_in_dir, 0o700)
    env = {k: v for k, v in os.environ.items() if k != 'DBUS_SESSION_BUS_ADDRESS'}
    env['HOME'] = str(sign_in_dir)
    env['USERPROFILE'] = str(sign_in_dir)
    env['GEMINI_HOME'] = str(sign_in_dir)
    env['SSH_CONNECTION'] = env.get('SSH_CONNECTION') or '127.0.0.1 0 127.0.0.1 0'
    env['AGY_ACP_FORCE_FILE_STORAGE'] = '1'
    env['AGY_CLI_DISABLE_AUTO_UPDATE'] = 'true'
    try:
        res = subprocess.run(
            [str(resolved_agy), 'acp', '--gemini-dir', str(sign_in_dir), '--app-data-dir', 'antigravity-acp', '--login'],
            env=env,
        )
        oauth_file = sign_in_dir / 'antigravity-acp/antigravity-oauth-token'
        acp_file = sign_in_dir / 'antigravity-acp/acp_token.json'
        if res.returncode != 0:
            return res.returncode
        if not oauth_file.exists() and not acp_file.exists():
            raise SystemExit(
                'Login exited cleanly, but no file-stored OAuth token was written. '
                'Ensure `agy` is using file storage and retry `agy-pool add`.'
            )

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
            raise SystemExit(f"Native `agy usage` verification failed: {usage_info.get('last_error', 'unknown')}")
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
                existing['epoch'] = int(existing.get('epoch', 0)) + 1
                if email:
                    existing['email'] = email
            else:
                target_id = validate_account_id(account_id)
                accounts.append({
                    'id': target_id,
                    'identity': identity,
                    'email': email,
                    'enabled': True,
                    'epoch': 0,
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
            state.save_quota_result(target_id, usage_info)
            state.bump_selection_revision()
        print(f'Enrolled {email or target_id}. New Antigravity sessions can use it automatically.')
        return 0
    finally:
        shutil.rmtree(sign_in_dir, ignore_errors=True)


def _resolve_account_selector(accounts: list[dict], selector: str) -> dict | None:
    if selector.isdigit():
        idx = int(selector)
        if 1 <= idx <= len(accounts):
            return accounts[idx - 1]
        return None
    low = selector.casefold()
    return next(
        (a for a in accounts if (a.get('email') or '').casefold() == low or a.get('id') == selector),
        None,
    )


def _remove_profile_safely(profile: Path) -> None:
    if profile.is_symlink():
        profile.unlink()
        return
    if profile.exists():
        shutil.rmtree(profile)


def cmd_remove(root: Path, agy_bin: Path | None, selectors: list[str]) -> int:
    if not selectors:
        raise SystemExit('Usage: agy-pool remove <index|email|id>... | --all')
    with file_lock(root / 'pool.lock'):
        state = PoolState(root, agy_bin)
        if not state.accounts:
            raise SystemExit('No accounts enrolled.')

        if selectors == ['--all']:
            targets = list(state.accounts)
        else:
            if '--all' in selectors:
                raise SystemExit('Cannot combine --all with specific account selectors.')
            targets = []
            seen_ids: set[str] = set()
            for sel in selectors:
                match = _resolve_account_selector(state.accounts, sel)
                if match is None:
                    raise SystemExit(f'Account not found: {sel}')
                if match['id'] not in seen_ids:
                    seen_ids.add(match['id'])
                    targets.append(match)

        remove_ids = {validate_account_id(a['id']) for a in targets}
        remaining = [a for a in state.accounts if a['id'] not in remove_ids]

        # Inspect any T3 binding from the active/removed profiles before deleting them.
        t3_binding: tuple[Path, str] | None = None
        for acct in targets:
            bp = profile_dir_for(acct['id'], root) / 't3-binding.json'
            if bp.exists() and not bp.is_symlink():
                try:
                    info = json.loads(bp.read_text(encoding='utf-8'))
                    if isinstance(info.get('t3_dir'), str) and isinstance(info.get('app_data_dir'), str):
                        t3_binding = (Path(info['t3_dir']), info['app_data_dir'])
                        break
                except (OSError, ValueError):
                    pass

        save_accounts(remaining, root)

        active_id = state.active_id()
        next_active: dict | None = None
        with state.db() as db:
            for acct_id in remove_ids:
                db.execute('DELETE FROM accounts WHERE id = ?', (acct_id,))
                db.execute('DELETE FROM quota_cache WHERE id = ?', (acct_id,))
            if active_id in remove_ids:
                db.execute("DELETE FROM preferences WHERE key = 'active'")
                next_active = next((a for a in remaining if a.get('enabled', True)), None)
                if next_active is not None:
                    db.execute("INSERT OR REPLACE INTO preferences VALUES ('active', ?)", (next_active['id'],))
                db.execute("DELETE FROM preferences WHERE key = 'manual_pin'")
        state.bump_selection_revision()
        for acct in targets:
            state.record_event(acct['id'], 'pool:remove', 'removed')

        for acct in targets:
            acct_id = validate_account_id(acct['id'])
            _remove_profile_safely(profile_dir_for(acct_id, root))
            lock_file = root / 'locks' / f'{acct_id}.lock'
            if lock_file.exists() or lock_file.is_symlink():
                lock_file.unlink(missing_ok=True)

        if next_active is not None and t3_binding is not None:
            t3_dir, app_data_dir = t3_binding
            if t3_dir.exists():
                new_prof = profile_dir_for(next_active['id'], root)
                ensure_profile_token(next_active, app_data_dir, root)
                sync_t3_display_token(new_prof, t3_dir, app_data_dir)

        for acct in targets:
            label = acct.get('email') or acct['id']
            print(f'Removed {label}.')
        if next_active is not None:
            print(f"Active Antigravity account switched to {next_active.get('email', next_active['id'])}.")
        elif active_id in remove_ids:
            print('No eligible active account remaining. Run `agy-pool add` to enroll an account.')
    return 0


def cmd_use(root: Path, agy_bin: Path | None, selector: str) -> int:
    with file_lock(root / 'pool.lock'):
        state = PoolState(root, agy_bin)
        chosen = _resolve_account_selector(state.accounts, selector)
        if chosen is None:
            raise SystemExit(f'Account not found: {selector}')
        if not chosen.get('enabled', True):
            reason = chosen.get('excludedReason') or 'excluded'
            raise SystemExit(f"Account {chosen.get('email', chosen['id'])} is excluded ({reason}).")
        try:
            if ensure_profile_token(chosen, 'antigravity-acp', state.root) is None:
                raise SystemExit(f"Account {chosen.get('email', chosen['id'])} has no usable native token.")
        except (OSError, ValueError) as exc:
            raise SystemExit(f"Account {chosen.get('email', chosen['id'])} token error: {exc}")

        with state.db() as db:
            cooldown = db.execute('SELECT until, reason FROM accounts WHERE id = ?', (chosen['id'],)).fetchone()
        if cooldown and cooldown[0] > time.time():
            raise SystemExit(f"Account {chosen.get('email', chosen['id'])} is cooling down ({cooldown[1]}).")
        state.reset_consecutive_errors(chosen['id'])
        state.set_active(chosen)
        state.set_manual_pin(chosen['id'])
        state.bump_selection_revision()
        state.record_event(chosen['id'], 'pool:use', 'manual-active')
        sync_all_t3_display_tokens(state.accounts, chosen, state.root)
        print(f"Active Antigravity account set to {chosen.get('email', chosen['id'])} (effective on next new session).")
    return 0


def _account_needs_ban_probe(acct: dict, cooldown_reason: str = '', force_live: bool = False) -> bool:
    if force_live:
        return True
    if not acct.get('enabled', True) and acct.get('excludedReason') in RESTRICTED_EXCLUDED_REASONS:
        return True
    if acct.get('needs_live_verify'):
        return True
    return cooldown_reason == 'verification-required'


def cmd_enable(root: Path, agy_bin: Path | None, selector: str, force: bool = False) -> int:
    state = PoolState(root, agy_bin)
    chosen = _resolve_account_selector(state.accounts, selector)
    if chosen is None:
        raise SystemExit(f'Account not found: {selector}')
    with state.db() as db:
        cd_row = db.execute('SELECT reason FROM accounts WHERE id = ?', (chosen['id'],)).fetchone()
    cd_reason = cd_row[0] if cd_row else ''
    label = chosen.get('email', chosen['id'])

    if not force and _account_needs_ban_probe(chosen, cd_reason, force_live=False):
        res = state.verify_restricted_account(chosen, timeout=CLI_PROBE_TIMEOUT, unlock_if_ok=True)
        u = res.get('usage') or {}
        q_str = f"[5h: {format_pct(u.get('five_hour'))}, weekly: {format_pct(u.get('weekly'))}]"
        if res.get('outcome') == 'still-restricted':
            usage_part = f'; usage showed {q_str}' if u.get('last_ok_at') else ''
            print(f"Account {label} is still restricted ({res.get('restriction')}{usage_part}). Keeping excluded.")
            return 1
        if res.get('outcome') not in ('released', 'ok'):
            print(f"Live verification failed for {label} ({res.get('error') or 'unknown'}). Keeping excluded (use --force to bypass).")
            return 1
        print(f'Ban released! Re-enabled {label} and verified via agy usage + live prompt {q_str}.')
        return 0

    with file_lock(root / 'pool.lock'):
        locked = PoolState(root, agy_bin)
        target = _resolve_account_selector(locked.accounts, selector)
        if target is None:
            raise SystemExit(f'Account not found: {selector}')
        with locked.db() as db:
            cd_row = db.execute('SELECT reason FROM accounts WHERE id = ?', (target['id'],)).fetchone()
        cd_reason = cd_row[0] if cd_row else ''
        prev_reason = target.pop('excludedReason', None)
        target['enabled'] = True
        if force and (prev_reason in RESTRICTED_EXCLUDED_REASONS or cd_reason == 'verification-required'):
            target['needs_live_verify'] = True
        else:
            target.pop('needs_live_verify', None)
        target['epoch'] = int(target.get('epoch', 0)) + 1
        save_accounts(locked.accounts, locked.root)
        locked.invalidate_account_state(target['id'])
        locked.bump_selection_revision()
        locked.record_event(target['id'], 'pool:enable', 'enabled-forced' if force else 'enabled')
        label = target.get('email', target['id'])
        print(f'Re-enabled {label} (quota cache cleared; run `agy-pool status` to verify).')
    return 0


HELP_TEXT = """Usage: agy-pool <command> [args]

Manage enrolled Google accounts for the native Antigravity (`agy`) pool.

Commands:
  status [acct] [--cached|--banned|--live]
                                  Check quota and update the active account (alias: `check`)
                                    --cached  Skip live probes (read cache)
                                    --banned  Live-test (`hi`) only banned accounts
                                    --live    Force `hi` + usage probe on target
  add                             Enroll a new Google account via `agy acp --login`
  use <index|email|id>            Set the active account for the next new session
  enable <index|email|id> [--force]
                                  Verify ban release via usage + `hi` before re-enabling
  remove <index|email|id>...      Remove one or more accounts (alias: `rm`)
  remove --all                    Remove all enrolled accounts
  help, -h, --help                Show this help message

Environment:
  AGY_POOL_ROOT               Pool data directory (default: ~/.local/share/t3-antigravity-pool)
  AGY_BIN                     Path to the real official `agy` binary
  AGY_POOL_MIN_REMAINING      Reserve quota fraction before rotating (default: 0.10)
  AGY_POOL_AUTO_RETIRE        Retire idle sessions below reserve (1=on, 0=off; default: 1)
"""


def main() -> int:
    args = sys.argv[1:]
    route_only = os.environ.get('AGY_POOL_MODE') == 'route'

    if not route_only:
        if not args or args[0] == 'help' or (args[0] != 'acp' and any(a in ('--help', '-h') for a in args)):
            print(HELP_TEXT, end='')
            return 0
        if args == ['add']:
            return cmd_add(ROOT)
        if args[0] in ('status', 'check'):
            return cmd_status(ROOT, None, args[1:])
        if args[0] == 'use':
            if len(args) != 2:
                raise SystemExit('Usage: agy-pool use <index|email|id>')
            return cmd_use(ROOT, None, args[1])
        if args[0] == 'enable':
            force = '--force' in args[1:]
            pos = [a for a in args[1:] if a != '--force']
            if len(pos) != 1 or any(a.startswith('-') for a in pos):
                raise SystemExit('Usage: agy-pool enable <index|email|id> [--force]')
            return cmd_enable(ROOT, None, pos[0], force=force)
        if args[0] in ('remove', 'rm'):
            return cmd_remove(ROOT, None, args[1:])
        if args[0] != 'acp':
            sys.stderr.write(f'Unknown command: {" ".join(args)}\n\n{HELP_TEXT}')
            return 2

    if is_routable_acp(args):
        return run_acp(args, ROOT)

    resolved_agy = resolve_agy_bin()
    os.environ.pop('AGY_POOL_MODE', None)
    os.execv(str(resolved_agy), [str(resolved_agy), *args])
    return 0


if __name__ == '__main__':
    sys.exit(main())
