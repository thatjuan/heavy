# heavy

heavy is a CPU queue for one machine. When several coding agents (or people) start builds and test runs at once, each command waits its turn and runs with a share of the cores, so ten parallel `xcodebuild` calls don't grind the machine to a halt.

A small broker runs as a login service and hands out leases from a CPU budget, which defaults to the core count minus two. You wrap a command in `heavy run`, and it waits in line, runs once granted, and returns the lease when its whole process group exits. Opt-in shims for `xcodebuild` and `swift` queue Apple builds and tests with no change to how they're called, and a pytest plugin queues test runs.

It runs on macOS and Linux, needs Node 22.18 or later, and has no other dependencies.

## Install

```sh
curl -fsSL https://raw.githubusercontent.com/thatjuan/heavy/main/install.sh | bash
```

This downloads heavy to `~/.local/share/heavy`, links `heavy` into `~/.local/bin`, and starts the broker as a login service (launchd on macOS, a systemd user service on Linux). Rerun it to upgrade. Make sure `~/.local/bin` is on your `PATH`; the installer tells you if it isn't.

To have every `xcodebuild` and `swift build`/`swift test` queue itself, add `--shims`:

```sh
curl -fsSL https://raw.githubusercontent.com/thatjuan/heavy/main/install.sh | bash -s -- --shims
```

The shims are links named `xcodebuild` and `swift` in `~/.local/bin`, so that directory must come before `/usr/bin` on your `PATH`. Light calls such as `xcodebuild -version` or `swift package resolve` run directly. To drop the shims later, delete the two links.

Other options: `--no-service` skips the login service (run `heavy broker` yourself), and `HEAVY_REF=v1.0.0` installs a tag or branch other than `main`. To install from a clone, run `./install.sh` inside it, and heavy runs from the clone.

## Usage

```sh
heavy run -- ./build.sh                   # wait for the default share, half the budget
heavy run --cpu 4 -- cargo build -j4      # ask for 4 units
heavy run --priority user -- npm test     # move ahead of one waiting job
heavy run --screen -- ./ui-tests.sh       # take the screen lock (see below)
heavy status                              # budgets, running and waiting jobs
heavy stats --since 7d                    # wait and run times from the job log
```

Ask for as many units as the command's parallelism, and pass the same number to the tool's own flag (`-j4`, `-n 4`). A request larger than the budget is capped at the budget. The shims add `-jobs` or `-j` themselves when the call doesn't set one: half the budget for builds and a quarter for `xcodebuild test`.

While a command waits, heavy prints its place in line to stderr every minute; stdout belongs to the command. Once granted, it runs in its own process group, and heavy stops the group (SIGTERM, then SIGKILL ten seconds later) when:

- the command passes its time limit: 60 minutes, 180 for `xcodebuild test`, 15 for `--screen`. Set `HEAVY_MINS=n` to change it for one call.
- the agent that started it exits. heavy looks up the nearest `claude` or `codex` process above it, and falls back to its parent.
- heavy itself gets SIGINT, SIGTERM or SIGHUP.

Each agent session (`CLAUDE_CODE_SESSION_ID`, `CODEX_THREAD_ID`, or the owning process) runs one job per budget at a time, and a `heavy` call made inside a granted job runs directly. If the broker isn't running, commands run directly with a note, so heavy never blocks work. `HEAVY_OFF=1` skips the queue for one call.

`--screen` draws from a separate budget with one unit, for UI test steps that need the display, real input or the clipboard. Screen steps run one at a time and don't wait for CPU jobs.

The broker survives restarts: a running job reconnects within 30 seconds and keeps its lease.

## Configure

heavy works with no configuration. To change a default, create `~/.config/heavy/config.json`:

```json
{
  "cpu": 12,
  "memoryPressureHold": true,
  "jobLog": true
}
```

| Key | Default | Effect |
| --- | --- | --- |
| `cpu` | cores minus 2 | Units in the CPU budget. |
| `memoryPressureHold` | `true` | On macOS, hold new jobs while the system reports memory pressure at warn or critical. Running jobs continue. |
| `jobLog` | `true` | Record each finished job for `heavy stats`. |

The broker reads the file on each request, so changes apply to the next job without a restart. Leave out any key to keep its default.

Finished jobs go to `~/Library/Logs/heavy-jobs.jsonl` on macOS and `~/.local/state/heavy/jobs.jsonl` on Linux. The broker's own errors go to `~/Library/Logs/heavy-broker.log` on macOS and to `journalctl --user -u heavy` on Linux.

## Queue pytest

The pytest plugin asks for as many units as xdist workers (`-n`), or one for a serial run, and lowers the worker count to the granted share. Put the plugin on `PYTHONPATH` and load it:

```sh
export PYTHONPATH="$HOME/.local/share/heavy/python:$PYTHONPATH"
PYTEST_PLUGINS=pytest_heavy pytest -n 8
```

From a clone, put its `python/` folder on `PYTHONPATH`. To load the plugin on every run, add `pytest_plugins = ["pytest_heavy"]` to the project's `conftest.py`. If the broker is unreachable, pytest runs with its own settings. The plugin can't stop a run that overstays its limit; use `heavy run --cpu 8 -- pytest -n 8` when you want that.

## Tell your coding agents

Add this to your `CLAUDE.md` or `AGENTS.md` so agents queue their heavy commands:

```markdown
- Run builds, test suites and other CPU-heavy commands through `heavy run --cpu n -- <cmd>`, with n matching the command's parallelism flag (`heavy --help`). `xcodebuild`, `swift build` and `swift test` queue themselves.
- A queued command may wait in line. Run it in the background or with a long timeout, don't kill or rerun it while it waits, and do what `heavy` prints.
```

## Uninstall

```sh
curl -fsSL https://raw.githubusercontent.com/thatjuan/heavy/main/install.sh | bash -s -- --uninstall
```

This stops the broker, removes the login service, the links in `~/.local/bin` and the downloaded copy. Your `config.json` and the job log stay.

## Development

```sh
pnpm install
pnpm test
pnpm typecheck
```

Node runs the TypeScript in `src/` directly, so there is no build step. `bin/heavy` is the entry point for the CLI, the shims and the broker.

## License

MIT
