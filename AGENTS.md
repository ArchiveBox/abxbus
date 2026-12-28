# abxbus Agent Guide

`abxbus` is the multi-runtime event bus used for typed events, handler execution, event history, timeout handling, and cross-language event contracts. Keep this repo on `main`.

## Shared Standards

- Use the single canonical checkout. Never create extra worktrees or duplicate clones. Before editing, read this guide and any local workspace guide, check the branch and inspect local changes.
- Read `README.md` for `EventBus`, `BaseEvent`, the runtime matrix, event bridges, and examples in Python, TypeScript, Rust, and Go.
- Use `uv` and `uv run` for Python commands. Do not use system `python`, direct `.venv/bin/python`, or `pip` commands.
- **Never invent new terminology, names or high-level labels.** Reuse or extend existing schemas and follow the repo’s naming and implementation patterns. Use existing helper APIs, fixtures, scripts and CLI commands.
- Keep edits focused and minimal. Do not add wrappers, shims, aliases, layers of naming drift, or extra abstraction layers unless absolutely required.
- Trace root causes from observed behavior. Every time you are tempted to add a retry, timeout, or fallback branch, ask if we can go a level or two deeper and prevent the underlying issue from happening in the first place. Don't assume existing code is a constraint we must work around, you are free to question upstream design decisions and propose improvements to avoid adding downstream complexity. Remember we don't care about Python API or plugin compat at all, do not add unnecessary defensiveness or compat code. We only need compat across published stable versions (no compat within dev is needed).
- **Always write WHY comments around complex code.** Explain the constraint or tradeoff and why you ruled out alternatives. Exclude comments and docstrings from line counts and diff size limits.

- Start behavior fixes with a failing test when a test is requested or practical. Do not weaken tests or assertions, skip tests, xfail tests, or accept flaky behavior.
- For tests and verification, use real events, buses, handlers, async execution, subprocesses when relevant, files, and existing fixtures. Never bypass user-facing flows. Never use mocks, monkeypatches, fakes or simulations, including for buses or handlers.
- Assert the actual event ordering, event history, handler results, timeouts, cancellation, side effects, and emitted records.
- Verify the full workflow through the same UI or CLI a user would use, with live sites and real data. Never use placeholders such as example.com, invented people or contrived examples. Never piece together a substitute from separate commands, browser sessions, hooks or saved outputs. Diagnose failures and rerun the workflow. Report blocked workflows as unverified.
- **Run all snapshot plugins for every archiving demo, capture verification and plugin change.** Archive multiple randomly chosen live URLs from Hacker News, even for changes to one plugin or none. Wait for completion, inspect saved outputs, report failures and skips, and use that run for all results, screenshots and demos. Never piece together a substitute from separate commands, browser sessions, hooks or saved outputs.
- **Screenshots are mandatory for every change without exception**, including backend, CLI, tests, configuration, documentation and rules. Before pushing any batch, opening a PR or reporting completion, show the user inspected screenshots of the change working. If taking a screenshot fails, troubleshoot and retry until you get it. Switch tools if needed. Never substitute other evidence.
- **Capture the running app, browser, device or terminal directly.** Show the actual UI for UI changes. Never fabricate or reconstruct screenshots, even from real output. No `termshot`, generated images, mockups, composites or scripts that recreate a display.
- **For logs, take a screenshot of the real terminal window showing verbatim application output.** Trigger the changed application through its normal UI, CLI or public API with real data. Show only logs it naturally emits while receiving and handling the action. Never retype, reformat, splice, simulate or add output.
- Open and visually inspect every screenshot at its captured size before showing it. Check correctness, alignment of text and icons, spacing, contrast, readability, clipping, overlap, missing assets, loading states and rendering glitches. Fix problems, recapture and inspect again.

- Never open a PR, including a draft, without an explicit user request.
- **Every PR description** must explain the need for the change, the alternatives actually considered and why you chose this approach. Include relevant reasoning from WHY comments. Embed the inspected workflow screenshots directly in the description and verify they render.

## Development Setup

```bash
uv sync --dev --all-extras --no-extra tachyon
pnpm --dir abxbus-ts install --frozen-lockfile
uv run pytest --collect-only -q
```

## User-Facing Setup

```bash
project_dir="$(mktemp -d)"
trap 'rm -rf "$project_dir"' EXIT
uv init --bare "$project_dir"
uv add --project "$project_dir" abxbus
```

Python usage:

```python
import asyncio
from abxbus import EventBus, BaseEvent

class UserEvent(BaseEvent[str]):
    username: str

async def handle_user(event: UserEvent) -> str:
    return event.username

async def main():
    bus = EventBus()
    bus.on(UserEvent, handle_user)
    event = await bus.emit(UserEvent(username="alice")).now()
    assert await event.event_result() == "alice"
    await bus.destroy()

asyncio.run(main())
```

## Basic Usage

```bash
uv run pytest -n auto --dist loadfile tests -q
uv run pytest tests/test_eventbus.py -q
env -u GIT_CONFIG_COUNT -u GIT_CONFIG_KEY_0 -u GIT_CONFIG_VALUE_0 uv run prek run --all-files
```

Dedicated CI jobs run `tests/test_cross_runtime_roundtrip.py` with all required
native tools and bridge services, and `tests/test_eventbus_performance.py` with
isolated performance thresholds.

Keep event ordering and replay behavior deterministic. Event lifecycle behavior belongs in the core bus implementation and its existing language-specific counterparts.
