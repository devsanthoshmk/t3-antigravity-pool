# t3-antigravity-pool

**Native per-session multi-account profile router for the Antigravity (`agy`) CLI and T3 Code.**

Route new `agy acp` sessions (including Gemini 4 Hydrogen and other Antigravity models) across multiple enrolled Google accounts based on live 5-hour and weekly quota—while keeping a single clean `Antigravity` provider in T3 Code.

---

## What It Solves

Adding multiple Antigravity provider instances in T3 Code duplicates models across the model picker and subagent configuration. **t3-antigravity-pool** keeps a single `Antigravity` provider configured in T3 Code and routes each new session behind the scenes:

- **Single provider in T3 Code:** No duplicate provider instances or model-picker bloat.
- **Native quota-aware routing:** Probes `agy usage --json` before launching new sessions and switches automatically when the active account drops below the remaining-quota threshold or hits a 5-hour/weekly limit.
- **Sticky active account:** Keeps using your active healthy account across sessions until its quota runs low, preserving cache locality and predictable behavior.
- **Zero proxy hacks:** No MITM HTTP proxy, custom endpoint patching, or token-forwarding glue.

---

## How It Works

`t3-antigravity-pool` acts as a lightweight wrapper around the official `agy` binary (`AGY_POOL_MODE=route`):

1. When T3 Code launches `agy acp`, the router checks cached and live quota (`agy usage --json`) for enrolled accounts inside isolated temporary `HOME` probes, coalesced with per-account file locks (`fcntl.flock`).
2. It picks the highest-tier eligible account (sticky active healthy account first, then highest remaining 5-hour quota, falling back cleanly if a probe times out).
3. It rewrites `--gemini-dir` (and `GEMINI_HOME`) to that account's isolated profile directory (`~/.local/share/t3-antigravity-pool/profiles/<id>`), then `execv`s the real `agy` binary.
4. **Native execution:** `agy` handles OAuth token refresh, project ID lookup, request headers, and Cloud Code API calls directly.
5. **Shared T3 Code workspace state:** Each isolated profile symlinks T3 Code's `brain/`, `conversations/`, `mcp/`, `builtin/`, `antigravity-cli/skills`, `GEMINI.md`, `AGENTS.md`, and `config` back to your primary T3 profile—keeping memory, conversations, rules, and skills unified while isolating credentials.
6. Non-routable commands (`agy --help`, `agy acp --login`, `agy usage`, etc.) pass straight through to `agy` untouched.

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

`install.sh` places `pool.py` and the `agy` router wrapper in `~/.local/share/t3-antigravity-pool/` and installs `agy-pool` into `~/.local/bin/agy-pool`.

---

## Usage

Enroll one or more Google accounts using the native `agy acp --login` flow:

```sh
agy-pool add
```

Check live 5-hour and weekly remaining quota across all enrolled accounts:

```sh
agy-pool status
```

Force a fresh `agy usage --json` verification across every account:

```sh
agy-pool check
```

Manually pin a specific account as active for the next new session (by 1-based index or email):

```sh
agy-pool use 2
agy-pool use user@example.com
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
| `AGY_POOL_MIN_REMAINING` | `0.02` | Minimum remaining quota fraction (`0.02` = 2%) before an active account rotates to a healthier one. |
| `AGY_POOL_USAGE_TTL` | `120` | Seconds to cache successful `agy usage --json` probe results. |
| `AGY_POOL_FAILURE_TTL` | `30` | Seconds to cache transient probe errors before retrying. |
| `AGY_POOL_LAUNCH_PROBE_TIMEOUT` | `10` | Per-account timeout (seconds) when probing usage during ACP session launch. |
| `AGY_POOL_LAUNCH_BUDGET` | `18` | Total time budget (seconds) across all probes during ACP session launch. |

---

## Running Tests

The test suite uses an isolated temporary directory and a mock `agy` binary—it does not touch live credentials or network endpoints:

```sh
python3 test_pool.py -v
```

---

## Considerations & Account Policy

- **Per-session routing:** Account selection occurs when a new `agy acp` session starts; active sessions stay pinned to their assigned profile and do not switch mid-conversation.
- **One T3 profile per pool:** Each routed profile binds canonically to the T3 profile directory that initialized it to protect active session state.
- **Provider Terms of Service:** Cycling multiple Google accounts for quota management may conflict with upstream provider Terms of Service and can carry a risk of account restriction or suspension. Use this tool thoughtfully, only with accounts you are authorized to operate, and at your own discretion.

---

## License

[MIT](LICENSE)
