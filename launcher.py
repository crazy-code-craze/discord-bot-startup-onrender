
#!/usr/bin/env python3
"""Run four Discord bots and automatically update/restart them."""

from __future__ import annotations

import asyncio
import logging
import os
import shutil
import sys
import time
from pathlib import Path

import aiohttp
from aiohttp import web

# --------------------------------------------------
# CONFIGURATION
# --------------------------------------------------

BASE_DIR = Path(os.getenv("BOT_BASE_DIR", "/opt/render/project/src/bots"))
POLL_SECONDS = max(60, int(os.getenv("BOT_POLL_SECONDS", "120")))

# Give Discord time between bot logins.
STARTUP_DELAY_SECONDS = max(
    30, int(os.getenv("BOT_STARTUP_DELAY_SECONDS", "120"))
)

# Longer restart delay prevents repeated login attempts.
RESTART_DELAY_SECONDS = max(
    120, int(os.getenv("BOT_RESTART_DELAY_SECONDS", "300"))
)

MAX_RESTART_DELAY_SECONDS = 1800
SHUTDOWN_GRACE_SECONDS = 15
PUBLIC_PORT = int(os.getenv("PORT", "10000"))

GITHUB_TOKEN = os.getenv("GITHUB_TOKEN", "")

CRASH_WEBHOOK = os.getenv("CRASH_WEBHOOK", "")

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s %(levelname)s [BOT-HUB] %(message)s",
)

log = logging.getLogger("BOT-HUB")

# --------------------------------------------------
# BOT CONFIGURATION
# --------------------------------------------------

BOTS = [
    {
        "name": "Ultra Reward",
        "repo": "https://github.com/crazy-code-craze/Ultra-Reward.git",
        "folder": "ultra-rewards",
        "token": "ULTRA_REWARD_TOKEN",
    },
    {
        "name": "Server-Police",
        "repo": "https://github.com/crazy-code-craze/server-police.git",
        "folder": "server-police",
        "token": "SERVER_POLICE_TOKEN",
    },
    {
        "name": "Server-Infinity",
        "repo": "https://github.com/crazy-code-craze/Server-infinity.git",
        "folder": "server-infinity",
        "token": "SERVER_INFINITY_TOKEN",
    },
    {
        "name": "Logger",
        "repo": "https://github.com/crazy-code-craze/logger.git",
        "folder": "logger",
        "token": "LOGGER_TOKEN",
    },
]

# --------------------------------------------------
# STATE
# --------------------------------------------------

processes = {}
restart_counts = {}
last_commits = {}
next_start_times = {}
stopping = False


# --------------------------------------------------
# GIT
# --------------------------------------------------

async def run_command(*args, cwd=None):
    process = await asyncio.create_subprocess_exec(
        *args,
        cwd=cwd,
        stdout=asyncio.subprocess.PIPE,
        stderr=asyncio.subprocess.PIPE,
    )

    stdout, stderr = await process.communicate()

    if process.returncode != 0:
        raise RuntimeError(
            stderr.decode(errors="replace")[-3000:]
        )

    return stdout.decode(errors="replace").strip()


def authenticated_repo(repo):
    if not GITHUB_TOKEN:
        return repo

    return repo.replace(
        "https://",
        f"https://{GITHUB_TOKEN}@",
        1,
    )


async def update_bot(bot):
    folder = BASE_DIR / bot["folder"]
    repo = authenticated_repo(bot["repo"])

    if not folder.exists():
        folder.parent.mkdir(parents=True, exist_ok=True)

        await run_command(
            "git", "clone", repo, str(folder)
        )

    else:
        await run_command(
            "git", "remote", "set-url", "origin", repo,
            cwd=folder,
        )

        await run_command(
            "git", "fetch", "origin",
            cwd=folder,
        )

        await run_command(
            "git", "reset", "--hard", "origin/HEAD",
            cwd=folder,
        )

    commit = await run_command(
        "git", "rev-parse", "HEAD",
        cwd=folder,
    )

    return commit


# --------------------------------------------------
# CRASH NOTIFICATIONS
# --------------------------------------------------

async def send_alert(message):
    if not CRASH_WEBHOOK:
        return

    try:
        async with aiohttp.ClientSession() as session:
            async with session.post(
                CRASH_WEBHOOK,
                json={"content": message[:1900]},
                timeout=aiohttp.ClientTimeout(total=10),
            ) as response:

                if response.status == 429:
                    log.warning("Crash webhook rate limited.")

    except Exception as exc:
        log.warning("Could not send crash notification: %s", exc)


# --------------------------------------------------
# BOT PROCESS MANAGEMENT
# --------------------------------------------------

async def stop_bot(name):
    process = processes.get(name)

    if not process or process.returncode is not None:
        return

    log.info("Stopping %s...", name)

    process.terminate()

    try:
        await asyncio.wait_for(
            process.wait(),
            timeout=SHUTDOWN_GRACE_SECONDS,
        )
    except asyncio.TimeoutError:
        process.kill()
        await process.wait()


async def start_bot(bot):
    name = bot["name"]
    folder = BASE_DIR / bot["folder"]
    token = os.getenv(bot["token"])

    if not token:
        log.error("%s has no token configured.", name)
        return

    if not (folder / "main.py").exists():
        log.error("%s is missing main.py.", name)
        return

    log.info("Starting %s...", name)

    env = os.environ.copy()
    env["DISCORD_TOKEN"] = token

    process = await asyncio.create_subprocess_exec(
        sys.executable,
        "-u",
        "main.py",
        cwd=folder,
        env=env,
    )

    processes[name] = process

    log.info("%s started with PID %s", name, process.pid)


async def restart_bot(bot, reason="scheduled restart"):
    name = bot["name"]

    await stop_bot(name)

    delay = restart_counts.get(name, 0)

    wait_seconds = min(
        RESTART_DELAY_SECONDS * (2 ** delay),
        MAX_RESTART_DELAY_SECONDS,
    )

    restart_counts[name] = min(delay + 1, 5)

    log.warning(
        "%s restarting in %s seconds. Reason: %s",
        name,
        wait_seconds,
        reason,
    )

    await asyncio.sleep(wait_seconds)

    if not stopping:
        await start_bot(bot)


async def monitor_bot(bot):
    name = bot["name"]

    while not stopping:
        process = processes.get(name)

        if process is None:
            await asyncio.sleep(10)
            continue

        if process.returncode is None:
            await asyncio.sleep(10)
            continue

        code = process.returncode

        log.error(
            "%s exited with code %s",
            name,
            code,
        )

        await send_alert(
            f"⚠️ **{name}** went offline. "
            f"Exit code: `{code}`. "
            f"Automatic restart scheduled."
        )

        await restart_bot(
            bot,
            reason=f"process exited with code {code}",
        )


# --------------------------------------------------
# GITHUB UPDATE MONITOR
# --------------------------------------------------

async def github_monitor():
    global stopping

    while not stopping:
        for bot in BOTS:
            try:
                commit = await update_bot(bot)
                previous = last_commits.get(bot["name"])

                if previous is None:
                    last_commits[bot["name"]] = commit
                    log.info(
                        "%s initial commit: %s",
                        bot["name"],
                        commit[:12],
                    )

                elif commit != previous:
                    log.info(
                        "New GitHub update for %s: %s",
                        bot["name"],
                        commit[:12],
                    )

                    last_commits[bot["name"]] = commit

                    await stop_bot(bot["name"])

                    await asyncio.sleep(STARTUP_DELAY_SECONDS)

                    await start_bot(bot)

            except Exception as exc:
                log.error(
                    "GitHub update check failed for %s: %s",
                    bot["name"],
                    exc,
                )

        await asyncio.sleep(POLL_SECONDS)


# --------------------------------------------------
# HEALTH CHECK
# --------------------------------------------------

async def health(request):
    return web.json_response({
        "status": "online",
        "bots": {
            bot["name"]: (
                "online"
                if (
                    processes.get(bot["name"])
                    and processes[bot["name"]].returncode is None
                )
                else "offline"
            )
            for bot in BOTS
        },
    })


async def start_health_server():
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

    log.info("Health server listening on port %s", PUBLIC_PORT)

    return runner


# --------------------------------------------------
# MAIN
# --------------------------------------------------

async def main():
    global stopping

    BASE_DIR.mkdir(parents=True, exist_ok=True)

    health_runner = await start_health_server()

    try:
        # Download/update all repositories first.
        for bot in BOTS:
            try:
                commit = await update_bot(bot)
                last_commits[bot["name"]] = commit

                log.info(
                    "%s repository ready: %s",
                    bot["name"],
                    commit[:12],
                )

            except Exception as exc:
                log.error(
                    "Could not prepare %s: %s",
                    bot["name"],
                    exc,
                )

        # Start bots one at a time.
        for index, bot in enumerate(BOTS):
            if index:
                log.info(
                    "Waiting %s seconds before next bot login.",
                    STARTUP_DELAY_SECONDS,
                )

                await asyncio.sleep(STARTUP_DELAY_SECONDS)

            try:
                await start_bot(bot)
            except Exception as exc:
                log.error(
                    "Could not start %s: %s",
                    bot["name"],
                    exc,
                )

        monitors = [
            asyncio.create_task(monitor_bot(bot))
            for bot in BOTS
        ]

        monitors.append(
            asyncio.create_task(github_monitor())
        )

        await asyncio.gather(*monitors)

    finally:
        stopping = True

        for bot in BOTS:
            await stop_bot(bot["name"])

        await health_runner.cleanup()


if __name__ == "__main__":
    try:
        asyncio.run(main())
    except KeyboardInterrupt:
        log.info("Launcher shutting down.")
