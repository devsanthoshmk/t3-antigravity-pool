# t3-antigravity-pool

**Native multi-account profile router and idle-boundary ACP supervisor for the Antigravity (`agy`) CLI and T3 Code.**

Route `agy acp` sessions (including Gemini 4 Hydrogen and other Antigravity models) across multiple enrolled Google accounts using live 5-hour and weekly quota—proactively rotating before exhaustion while keeping a single clean `Antigravity` provider in T3 Code and zero HTTP MITM proxies.

---

## What It Solves

Adding multiple Antigravity provider instances in T3 Code duplicates models across the model picker and subagent configuration. **t3-antigravity-pool** keeps a single `Antigravity` provider configured in T3 Code and manages quota across enrolled accounts behind the scenes:

- **Single provider in T3 Code:** No duplicate provider instances or model-picker bloat.
- **Cache-first fast startup:** Launches `agy acp` immediately from cached quota in `state.sqlite` (typically `< 50 ms` wrapper overhead) without blocking new threads on `agy usage --json`, while `AcpSupervisor` refreshes stale readings in the background between turns. Set `AGY_POOL_BLOCKING_LAUNCH_PROBE=1` to force synchronous pre-launch probing.
- **Proactive 10% reserve & quarantine protection:** Automatically rotates away from accounts once remaining 5-hour or weekly quota drops below `10%` (`AGY_POOL_MIN_REMAINING=0.10`), and automatically quarantines (`upstream-tos-disabled`) or cools down (`verification-required`) accounts upon verified provider-authored error provenance—never false-triggering on quoted chat text.
- **Sticky active selection & manual pinning:** Keeps your active healthy account sticky across single transient probe hiccups (`timeout` / `usage-failed`) via `consecutive_errors` grace, and honours manual `agy-pool use` switches across T3 bindings and cached launches via `selection_revision`.
- **Zero proxy hacks:** No MITM HTTP proxy, custom endpoint patching, or token-forwarding glue—the official `agy` binary handles all upstream calls directly.

---

## How It Works

`t3-antigravity-pool` wraps the official `agy` binary via `~/.local/share/t3-antigravity-pool/agy` (`AGY_POOL_MODE=route`):

1. **Parallel, shared-deadline quota probing:** When T3 Code launches `agy acp`, the router runs `agy usage --json` probes in parallel inside isolated temporary `HOME` directories with per-account file locks (`fcntl.flock`) and a shared launch budget. Successful readings (`last_ok_at`) and transient errors (`last_error`) are tracked separately so temporary timeouts never erase prior good quota data or clear active cooldowns.
2. **Tiered account selection:** Picks the highest-tier eligible account (verified healthy accounts above the 10% reserve first, keeping the active account sticky while healthy, and falling back cleanly when probes time out).
3. **Isolated native profile launch:** Rewrites `--gemini-dir` (and `GEMINI_HOME`) to the selected account's profile directory (`~/.local/share/t3-antigravity-pool/profiles/<id>`), syncs T3's display token, and symlinks shared T3 workspace state (`brain/`, `conversations/`, `mcp/`, `builtin/`, `antigravity-cli/skills`, `GEMINI.md`, `AGENTS.md`, and `config`) back to your primary T3 profile so memory, conversations, rules, and skills stay unified while credentials remain isolated.
4. **Idle-boundary ACP stdio supervisor (`AGY_POOL_AUTO_RETIRE=1`):** When enabled, the supervisor forwards raw JSON-RPC frames untouched over binary non-blocking I/O (`selectors`):
   - Never interrupts mid-turn, mid-frame, or while client requests, agent permission/RPC calls, or tool calls are active.
   - Checks quota in the background between settled turns (with debouncing, using cached healthy replacements first or probing sequentially so remaining accounts aren't woken unnecessarily).
   - Inspects provider-authored turn errors (JSON-RPC error payloads and `conversations/<id>.db` error rows) to automatically quarantine ToS-disabled accounts (`enabled=false`, rotated away even without a replacement) or cool down verification-required accounts, fenced by account `epoch`.
   - If the active account drops below the reserve threshold and a healthier replacement exists, updates the active account and T3's display token, then exits cleanly once T3 is verified idle (`AGY_POOL_SETTLE_SECONDS`). On the next prompt, T3 Code relaunches `agy acp` on the healthier account and resumes the conversation via `session/load`.
   - Set `AGY_POOL_AUTO_RETIRE=0` to disable supervision and `execv` `agy` directly.
5. **Clean mode isolation & pass-through:** Non-routable commands (`agy --help`, `agy acp --login`, `agy usage`, etc.) pass straight through to `agy`. The `agy-pool` admin CLI explicitly unsets `AGY_POOL_MODE` so `agy-pool status` (`check`) and `agy-pool use` work cleanly even when invoked from inside an active Antigravity session.

---

## Prerequisites

- **Python 3.10+**
- **Official `agy` CLI** installed and available on `PATH` (or via `AGY_BIN`)
- **T3 Code**

---

## Installation

```sh
git clone https://github.com/devsanthoshmk/t3-antigravity-pool.git
cd t3-antigravity-pool
./install.sh
```

`install.sh` performs atomic temp-file-and-rename installations of `pool.py` and the `agy` router wrapper into `~/.local/share/t3-antigravity-pool/` and `agy-pool` into `~/.local/bin/agy-pool`, avoiding race conditions if `agy` is running during an upgrade.

---

## Usage

Enroll one or more Google accounts using the native `agy acp --login` flow:

```sh
agy-pool add
```

Check & verify account status (`check` is an alias for `status`). Enabled accounts run `agy usage --json`; banned/restricted accounts (`upstream-tos-disabled`, `verification-required`, or `needs_live_verify`) automatically also run an isolated `agy -p hi` turn to verify whether an upstream ban has been released (auto-unlocking if confirmed):

```sh
agy-pool status                   # Live usage check (+ `hi` probe on banned accounts only)
agy-pool status --cached          # Instant cached view (no live probes)
agy-pool status --banned          # Live-test (`usage` + `hi`) only banned/restricted accounts
agy-pool status 4 --live          # Force usage + live `hi` check on a specific account
```

`agy-pool check` accepts the same arguments as `status`. A full live check
refreshes the account selection after all probes finish. It keeps a healthy
active account, promotes the best eligible replacement if needed, and clears
the active selection when every account is unusable. The active marker and T3
display token reflect the selection for the next ACP launch. An ACP process
already serving a conversation keeps its credentials until it exits or retires.

`--cached` only displays local state. Scoped checks refresh the requested
accounts and can quarantine or restore them when live verification confirms a
change. Recovery checks run when invoked. A quota reading alone never clears a
verification cooldown, and a successful live check can still leave the account
cooling down if its quota is exhausted.

Manually pin an eligible account for the next new session by 1-based index, email, or account ID. Accounts in an active cooldown are unavailable:

```sh
agy-pool use 2
agy-pool use user@example.com
```

Re-enable an excluded account after resolving an upstream restriction/appeal (automatically verifies ban release with `agy usage --json` + `agy -p hi` before unlocking, unless `--force` is passed):

```sh
agy-pool enable 4
agy-pool enable 4 --force         # Bypass live check (marks account for check on next `agy-pool status`)
```

Remove enrolled accounts safely (deletes only that account's isolated credentials/cache while keeping shared T3 Code conversations intact):

```sh
agy-pool remove 1
agy-pool remove user@example.com
agy-pool rm --all
```

Show full CLI help:

```sh
agy-pool --help
```

---

## T3 Code Configuration

Point T3 Code's Antigravity provider binary to the installed router wrapper instead of the raw `agy` binary.

### Option 1: T3 Code Settings UI

1. Open **T3 Code Settings** → **Providers** → **Antigravity**.
2. Set the **Binary Path** to:
   ```text
   ~/.local/share/t3-antigravity-pool/agy
   ```
   *(If the field does not expand `~`, enter the full absolute path printed by `./install.sh`, e.g. `/home/<user>/.local/share/t3-antigravity-pool/agy`.)*

### Option 2: `settings.json`

Edit your T3 Code `settings.json` and expand `~` to your absolute home directory path:

```json
{
  "providerInstances": {
    "antigravity": {
      "config": {
        "binaryPath": "/home/YOUR_USER/.local/share/t3-antigravity-pool/agy"
      }
    }
  }
}
```

> **Important:** Make sure `binaryPath` uses the full expanded path in `settings.json` (JSON does not expand `~`).

---

## Configuration (Environment Variables)

| Variable | Default | Description |
| --- | --- | --- |
| `AGY_BIN` | Auto-detected (`agy` on `PATH` or `~/.local/bin/agy`) | Path to the real official `agy` binary. |
| `AGY_POOL_ROOT` | `~/.local/share/t3-antigravity-pool` | Directory storing `accounts.json`, `state.sqlite`, locks, and isolated profiles. |
| `AGY_POOL_MIN_REMAINING` | `0.10` | Minimum remaining quota fraction (`0.10` = 10%) before an active account rotates to a healthier one. |
| `AGY_POOL_USAGE_TTL` | `300` | Seconds to cache successful `agy usage --json` probe results. |
| `AGY_POOL_FAILURE_TTL` | `30` | Seconds to cache transient probe errors before retrying. |
| `AGY_POOL_LAUNCH_PROBE_TIMEOUT` | `8` | Per-account timeout (seconds) when probing usage during ACP session launch. |
| `AGY_POOL_LAUNCH_BUDGET` | `12` | Total shared time budget (seconds) across parallel probes during ACP session launch. |
| `AGY_POOL_CLI_PROBE_TIMEOUT` | `30` | Timeout and shared budget (seconds) for manual `agy-pool status` (`check`) probes. |
| `AGY_POOL_AUTO_RETIRE` | `1` | Enable (`1`) or disable (`0`) the idle-boundary ACP stdio supervisor for automatic turn-boundary rotation. |
| `AGY_POOL_RETIRE_DEBOUNCE` | `120` | Minimum seconds between routine background quota checks after settled turns. |
| `AGY_POOL_EXPEDITED_MIN_INTERVAL` | `20` | Minimum shared seconds between expedited post-error background probes. |
| `AGY_POOL_SETTLE_SECONDS` | `1.5` | Quiet idle period (seconds) with no pending RPCs, tools, or buffered stdio before retiring a session. |
| `AGY_POOL_BLOCKING_LAUNCH_PROBE` | `0` | Set to `1` to force synchronous `agy usage --json` probing before starting `agy acp` instead of cache-first fast startup. |

---

## Running Tests

The isolated test suite (`21` tests) uses temporary directories and a mock `agy` binary—covering the 10% reserve rules, parallel shared-deadline probing, sequential replacement probing, stale-replacement probe budgets, cache-first fast startup, transient-error grace and manual `use` stickiness, provider-authored ToS quarantine (`step_payload` inspection, ignoring `gen_metadata` / quoted chat text, `enable` verification, and `epoch` fencing), targeted ban-release verification (`check` / `check --banned` / `check <acct> --live`), legacy cache migration and error preservation, idle-boundary retirement, outliving tool/RPC protection, mid-settle abort on new prompts, T3 binding safety, `AGY_POOL_MODE` / `SSH_CONNECTION` isolation, `agy-pool add` file-storage enrollment, CLI help, and safe account removal—without touching live credentials or network endpoints:

```sh
python3 test_pool.py -v
```

---

## Considerations & Account Policy

- **Turn-boundary rotation scope:** Automatic rotation operates across settled turn boundaries so active generations and tool executions are never disrupted; a single very large turn can consume more than the `10%` reserve before the next boundary check runs.
- **One T3 profile per pool:** Each routed profile binds canonically to the T3 profile directory that initialized it to protect active session state.
- **Provider Terms of Service:** Cycling multiple Google accounts for quota management may conflict with upstream provider Terms of Service and can carry a risk of account restriction or suspension. Use this tool thoughtfully, only with accounts you are authorized to operate, and at your own discretion.

---

## License

[MIT](LICENSE)
