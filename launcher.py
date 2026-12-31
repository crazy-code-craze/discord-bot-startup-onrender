#!/usr/bin/env python3
"""Run and supervise four Discord bots from GitHub on one Render service."""

from __future__ import annotations

import asyncio
import logging
import os
import shutil
import signal
import sys
import time
from contextlib import suppress
from pathlib import Path

from aiohttp import web

# --------------------------------------------------
# SETTINGS
# --------------------------------------------------

PUBLIC_PORT = int(os.getenv("PORT", "10000"))
BASE_DIR = Path(os.getenv("BOT_BASE_DIR", "/opt/render/project/src/bots"))

STARTUP_DELAY_SECONDS = max(
    120, int(os.getenv("BOT_STARTUP_DELAY_SECONDS", "300"))
)
RATE_LIMIT_COOLDOWN_SECONDS = max(
    900, int(os.getenv("DISCORD_RATE_LIMIT_COOLDOWN_SECONDS", "1800"))
)
RESTART_DELAY_SECONDS = max(
    300, int(os.getenv("BOT_RESTART_DELAY_SECONDS", "900"))
)
MAX_RESTART_DELAY_SECONDS = max(
    RESTART_DELAY_SECONDS,
    int(os.getenv("BOT_MAX_RESTART_DELAY_SECONDS", "21600")),
)
POLL_SECONDS = max(120, int(os.getenv("BOT_POLL_SECONDS", "300")))
RECOVERY_RESET_SECONDS = max(
    60, int(os.getenv("BOT_RECOVERY_RESET_SECONDS", "300"))
)
SHUTDOWN_GRACE_SECONDS = 15

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s %(levelname)s [BOT-HUB] %(message)s",
)
log = logging.getLogger("BOT-HUB")

# The token entries must exactly match the Render environment-variable names.

BOTS = [
    {
        "name": "Server-Police",
        "repo": "https://github.com/crazy-code-craze/server-police.git",
        "folder": "server-police",
        "token_env": "server-police",
        "port": "18102",
    },
    {
        "name": "Server-Infinity",
        "repo": "https://github.com/crazy-code-craze/Server-infinity.git",
        "folder": "server-infinity",
        "token_env": "server-infinity",
        "port": "18103",
    },
    {
        "name": "Logger",
        "repo": "https://github.com/crazy-code-craze/logger.git",
        "folder": "logger",
        "token_env": "logger",
        "port": "18104",
    },
    {
        "name": "Ultra Reward",
        "repo": "https://github.com/crazy-code-craze/Ultra-Reward.git",
        "folder": "ultra-rewards",
        "token_env": "ultra-rewards",
        "port": "18101",
    },
]

# Runtime state is initialized in main().
stop_event: asyncio.Event
login_lock: asyncio.Lock
process_stop_locks: dict[str, asyncio.Lock]

processes: dict[str, asyncio.subprocess.Process] = {}
states: dict[str, dict] = {}
next_login_at = 0.0
global_rate_limit_until = 0.0


# --------------------------------------------------
# SMALL HELPERS
# --------------------------------------------------


def bot_folder(bot: dict) -> Path:
    return BASE_DIR / bot["folder"]


async def sleep_or_stop(seconds: float) -> bool:
    """Sleep unless shutdown is requested. Return True when stopping."""
    try:
        await asyncio.wait_for(
            stop_event.wait(),
            timeout=max(0.0, seconds),
        )
        return True
    except asyncio.TimeoutError:
        return stop_event.is_set()


async def run_command(*args: str, cwd: Path | None = None) -> str:
    proc = await asyncio.create_subprocess_exec(
        *args,
        cwd=str(cwd) if cwd else None,
        stdout=asyncio.subprocess.PIPE,
        stderr=asyncio.subprocess.PIPE,
    )

    stdout, stderr = await proc.communicate()

    if proc.returncode != 0:
        message = (
            stderr.decode(errors="replace")
            or stdout.decode(errors="replace")
        )
        raise RuntimeError(message[-3000:])

    return stdout.decode(errors="replace").strip()


# --------------------------------------------------
# GITHUB UPDATE CHECKS
# --------------------------------------------------


async def prepare_repository(bot: dict) -> str:
    """Clone the bot's main branch or update the existing checkout."""
    folder = bot_folder(bot)
    folder.parent.mkdir(parents=True, exist_ok=True)

    if not (folder / ".git").is_dir():
        if folder.exists():
            shutil.rmtree(folder)

        log.info("Cloning %s from GitHub...", bot["name"])

        await run_command(
            "git",
            "clone",
            "--branch",
            "main",
            "--single-branch",
            bot["repo"],
            str(folder),
        )

    else:
        await run_command(
            "git",
            "remote",
            "set-url",
            "origin",
            bot["repo"],
            cwd=folder,
        )

        await run_command(
            "git",
            "fetch",
            "origin",
            "main",
            cwd=folder,
        )

        await run_command(
            "git",
            "reset",
            "--hard",
            "origin/main",
            cwd=folder,
        )

    if not (folder / "main.py").is_file():
        raise FileNotFoundError(
            f"{bot['name']} repository does not contain main.py"
        )

    commit = await run_command(
        "git",
        "rev-parse",
        "HEAD",
        cwd=folder,
    )

    states[bot["name"]]["commit"] = commit

    log.info(
        "%s repository ready at %s",
        bot["name"],
        commit[:12],
    )

    return commit


async def check_for_update(bot: dict) -> bool:
    """Fetch GitHub metadata and report whether main has a newer commit."""
    folder = bot_folder(bot)

    await run_command(
        "git",
        "fetch",
        "origin",
        "main",
        cwd=folder,
    )

    remote_sha = await run_command(
        "git",
        "rev-parse",
        "origin/main",
        cwd=folder,
    )

    current_sha = states[bot["name"]].get("commit")

    if remote_sha == current_sha:
        return False

    log.info(
        "New GitHub commit detected for %s: %s (was %s)",
        bot["name"],
        remote_sha[:12],
        (current_sha or "unknown")[:12],
    )

    return True


async def apply_github_update(bot: dict) -> None:
    """Replace the checkout only after its running bot process has stopped."""
    folder = bot_folder(bot)

    await run_command(
        "git",
        "reset",
        "--hard",
        "origin/main",
        cwd=folder,
    )

    if not (folder / "main.py").is_file():
        raise FileNotFoundError(
            f"Updated {bot['name']} repository has no main.py"
        )

    commit = await run_command(
        "git",
        "rev-parse",
        "HEAD",
        cwd=folder,
    )

    states[bot["name"]]["commit"] = commit

    log.info(
        "Updated %s to GitHub commit %s",
        bot["name"],
        commit[:12],
    )


# --------------------------------------------------
# SHARED DISCORD LOGIN THROTTLE
# --------------------------------------------------


async def wait_for_login_slot(bot_name: str) -> bool:
    """Allow only one bot login at a time, with a delay between attempts."""
    global next_login_at

    while not stop_event.is_set():
        async with login_lock:
            now = time.monotonic()

            wait_seconds = max(
                0.0,
                next_login_at - now,
                global_rate_limit_until - now,
            )

            if wait_seconds <= 0:
                next_login_at = now + STARTUP_DELAY_SECONDS

                log.info(
                    "Login slot granted to %s",
                    bot_name,
                )

                return True

        log.warning(
            "%s waiting %.0f seconds before its next Discord login attempt",
            bot_name,
            wait_seconds,
        )

        if await sleep_or_stop(min(wait_seconds, 30)):
            return False

    return False


# --------------------------------------------------
# BOT PROCESS OUTPUT
# --------------------------------------------------


async def read_bot_output(bot: dict, proc, state: dict) -> None:
    """Forward bot output to Render logs and detect Discord rate limits."""
    global global_rate_limit_until

    if proc.stdout is None:
        return

    async for raw_line in proc.stdout:
        line = raw_line.decode(errors="replace").rstrip()

        if not line:
            continue

        log.info("[%s] %s", bot["name"], line)

        lower = line.lower()

        is_global_429 = (
            "429 too many requests" in lower
            or "exceeding global rate limits" in lower
            or "global rate limit" in lower
        )

        if is_global_429:
            state["rate_limited"] = True
            state["status"] = "discord_rate_limited"

            global_rate_limit_until = max(
                global_rate_limit_until,
                time.monotonic() + RATE_LIMIT_COOLDOWN_SECONDS,
            )

            log.error(
                "Discord rate limit detected for %s. "
                "All new bot logins are paused for at least %s seconds.",
                bot["name"],
                RATE_LIMIT_COOLDOWN_SECONDS,
            )

        if (
            "online as" in lower
            or "logged in as" in lower
            or "has connected to the gateway" in lower
        ):
            state["status"] = "online"

            log.info(
                "%s reported that it is connected to Discord",
                bot["name"],
            )


# --------------------------------------------------
# START / STOP BOT PROCESSES
# --------------------------------------------------


async def start_bot(bot: dict):
    name = bot["name"]
    state = states[name]
    folder = bot_folder(bot)

    token = os.getenv(bot["token_env"], "").strip()

    if not token:
        state["status"] = "missing_token"

        log.error(
            "%s is missing Render environment variable %s",
            name,
            bot["token_env"],
        )

        return None, None

    if not (folder / "main.py").is_file():
        state["status"] = "missing_main_py"

        log.error(
            "%s is missing main.py",
            name,
        )

        return None, None

    child_env = os.environ.copy()

    # Do not pass the other bots' token variables into this child process.
    for other_bot in BOTS:
        child_env.pop(other_bot["token_env"], None)

    child_env["DISCORD_TOKEN"] = token
    child_env["PORT"] = bot["port"]
    child_env["PYTHONUNBUFFERED"] = "1"

    state["status"] = "starting"
    state["rate_limited"] = False

    log.info("Starting %s...", name)

    proc = await asyncio.create_subprocess_exec(
        sys.executable,
        "-u",
        "main.py",
        cwd=str(folder),
        env=child_env,
        stdout=asyncio.subprocess.PIPE,
        stderr=asyncio.subprocess.STDOUT,
    )

    processes[name] = proc
    state["pid"] = proc.pid

    log.info(
        "%s process started with PID %s",
        name,
        proc.pid,
    )

    output_task = asyncio.create_task(
        read_bot_output(bot, proc, state)
    )

    return proc, output_task


async def stop_bot(bot_name: str, proc) -> None:
    """Stop a child process safely, even if shutdown paths overlap."""
    if proc is None:
        return

    lock = process_stop_locks[bot_name]

    async with lock:
        if proc.returncode is not None:
            return

        log.info(
            "Stopping %s (PID %s)...",
            bot_name,
            proc.pid,
        )

        with suppress(ProcessLookupError):
            proc.terminate()

        try:
            await asyncio.wait_for(
                proc.wait(),
                timeout=SHUTDOWN_GRACE_SECONDS,
            )

        except asyncio.TimeoutError:
            with suppress(ProcessLookupError):
                proc.kill()

            await proc.wait()


# --------------------------------------------------
# ONE SUPERVISOR PER BOT
# --------------------------------------------------


async def supervise_bot(bot: dict, index: int) -> None:
    name = bot["name"]
    state = states[name]
    failures = 0

    # Stagger the first launch of each bot.
    if await sleep_or_stop(index * STARTUP_DELAY_SECONDS):
        return

    while not stop_event.is_set():
        proc = None
        output_task = None

        try:
            # IMPORTANT FIX:
            # Fetch the latest GitHub code before EVERY startup/restart.
            # This prevents a failed bot from repeatedly running old code.
            await prepare_repository(bot)

            if not await wait_for_login_slot(name):
                break

            proc, output_task = await start_bot(bot)

            if proc is None:
                if await sleep_or_stop(RESTART_DELAY_SECONDS):
                    break

                continue

            started_at = time.monotonic()
            next_update_check = started_at + POLL_SECONDS
            update_found = False

            # Monitor the process without creating overlapping proc.wait() tasks.
            while not stop_event.is_set() and proc.returncode is None:
                now = time.monotonic()

                wait_for = min(
                    10.0,
                    max(0.1, next_update_check - now),
                )

                if await sleep_or_stop(wait_for):
                    break

                if stop_event.is_set() or proc.returncode is not None:
                    break

                if time.monotonic() >= next_update_check:
                    next_update_check = time.monotonic() + POLL_SECONDS

                    try:
                        update_found = await check_for_update(bot)

                    except Exception as exc:
                        log.error(
                            "GitHub update check failed for %s: %s",
                            name,
                            exc,
                        )

                    if update_found:
                        await stop_bot(name, proc)
                        await apply_github_update(bot)
                        break

            if stop_event.is_set():
                await stop_bot(name, proc)

                if output_task is not None:
                    await output_task

                break

            if output_task is not None:
                await output_task

            if processes.get(name) is proc:
                processes.pop(name, None)

            state["pid"] = None

            if update_found:
                state["status"] = "restarting_for_update"
                failures = 0
                continue

            uptime = time.monotonic() - started_at
            was_rate_limited = bool(state.get("rate_limited"))

            if uptime >= RECOVERY_RESET_SECONDS and not was_rate_limited:
                failures = 0

            failures = min(failures + 1, 8)

            base_delay = (
                RATE_LIMIT_COOLDOWN_SECONDS
                if was_rate_limited
                else RESTART_DELAY_SECONDS
            )

            delay = min(
                base_delay * (2 ** (failures - 1)),
                MAX_RESTART_DELAY_SECONDS,
            )

            state["status"] = (
                "discord_rate_limited"
                if was_rate_limited
                else "offline"
            )

            log.error(
                "%s exited with code %s; next retry in %s seconds",
                name,
                proc.returncode,
                delay,
            )

            if await sleep_or_stop(delay):
                break

        except Exception as exc:
            log.exception(
                "Supervisor error for %s: %s",
                name,
                exc,
            )

            if proc is not None:
                await stop_bot(name, proc)

                if output_task is not None:
                    with suppress(Exception):
                        await output_task

            if processes.get(name) is proc:
                processes.pop(name, None)

            state["pid"] = None
            state["status"] = "supervisor_error"

            failures = min(failures + 1, 8)

            delay = min(
                RESTART_DELAY_SECONDS * (2 ** (failures - 1)),
                MAX_RESTART_DELAY_SECONDS,
            )

            if await sleep_or_stop(delay):
                break

    state["status"] = "stopped"


# --------------------------------------------------
# RENDER HEALTH ENDPOINT
# --------------------------------------------------


async def health(_request):
    bot_status = {}

    for bot in BOTS:
        name = bot["name"]
        state = states.get(name, {})
        proc = processes.get(name)

        running = bool(
            proc and proc.returncode is None
        )

        bot_status[name] = {
            "status": state.get("status", "starting"),
            "process_running": running,
            "pid": proc.pid if running else None,
            "commit": (state.get("commit") or "")[:12] or None,
        }

    return web.json_response({
        "service": "Discord Bot Hub",
        "status": "online",
        "bots": bot_status,
    })


# --------------------------------------------------
# MAIN
# --------------------------------------------------


async def main() -> None:
    global stop_event, login_lock, process_stop_locks
    global next_login_at, global_rate_limit_until

    stop_event = asyncio.Event()
    login_lock = asyncio.Lock()

    process_stop_locks = {
        bot["name"]: asyncio.Lock()
        for bot in BOTS
    }

    next_login_at = 0.0
    global_rate_limit_until = 0.0

    BASE_DIR.mkdir(parents=True, exist_ok=True)

    for bot in BOTS:
        states[bot["name"]] = {
            "status": "preparing",
            "pid": None,
            "commit": None,
            "rate_limited": False,
        }

    loop = asyncio.get_running_loop()

    for sig in (signal.SIGTERM, signal.SIGINT):
        with suppress(NotImplementedError, RuntimeError):
            loop.add_signal_handler(
                sig,
                stop_event.set,
            )

    app = web.Application()
    app.router.add_get("/", health)
    app.router.add_get("/health", health)

    runner = web.AppRunner(app)
    await runner.setup()

    site = web.TCPSite(
        runner,
        "0.0.0.0",
        PUBLIC_PORT,
    )

    await site.start()

    log.info(
        "Health server listening on port %s",
        PUBLIC_PORT,
    )

    # Prepare repositories before bot login attempts begin.
    for bot in BOTS:
        try:
            await prepare_repository(bot)

        except Exception as exc:
            states[bot["name"]]["status"] = "repository_error"

            log.exception(
                "Could not prepare %s: %s",
                bot["name"],
                exc,
            )

    tasks = [
        asyncio.create_task(
            supervise_bot(bot, index),
            name=f"supervisor-{bot['name']}",
        )
        for index, bot in enumerate(BOTS)
    ]

    log.info("All four bot supervisors are running.")

    try:
        await stop_event.wait()

    finally:
        stop_event.set()

        log.info(
            "Shutdown requested; stopping bot processes..."
        )

        await asyncio.gather(
            *(
                stop_bot(
                    bot["name"],
                    processes.get(bot["name"]),
                )
                for bot in BOTS
            ),
            return_exceptions=True,
        )

        await asyncio.gather(
            *tasks,
            return_exceptions=True,
        )

        await runner.cleanup()

        log.info("Launcher shut down cleanly.")


if __name__ == "__main__":
    try:
        asyncio.run(main())

    except KeyboardInterrupt:
        pass
