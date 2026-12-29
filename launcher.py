 #!/usr/bin/env python3
"""Run four Discord bots and automatically restart each one when its GitHub repo changes."""

from __future__ import annotations

import hashlib
import logging
import os
import re
import shutil
import signal
import subprocess
import sys
import threading
import time
import venv
from pathlib import Path
from typing import Any

import json
import urllib.request
import urllib.error
from datetime import datetime, timezone


from flask import Flask, jsonify
from werkzeug.serving import make_server

logging.basicConfig(
    level=os.getenv("LOG_LEVEL", "INFO").upper(),
    format="%(asctime)s %(levelname)s [BOT-HUB] %(message)s",
)
log = logging.getLogger("bot-hub")

# The repositories are checked every 60 seconds by default.
POLL_SECONDS = max(15, int(os.getenv("BOT_POLL_SECONDS", "60")))
HEARTBEAT_SECONDS = 5
RESTART_DELAY_SECONDS = max(3, int(os.getenv("BOT_RESTART_DELAY_SECONDS", "50")))
SHUTDOWN_GRACE_SECONDS = 12
# Avoid flooding Discord when a bot is stuck in a crash/restart loop.
CRASH_ALERT_COOLDOWN_SECONDS = max(60, int(os.getenv("CRASH_ALERT_COOLDOWN_SECONDS", "900")))
RECOVERY_RESET_SECONDS = max(60, int(os.getenv("RECOVERY_RESET_SECONDS", "300")))
PUBLIC_PORT = int(os.getenv("PORT", "10000"))
RUNTIME = Path(os.getenv("BOT_RUNTIME_DIR", "/tmp/discord-bot-hub"))
REPOS_DIR = RUNTIME / "repos"
VENVS_DIR = RUNTIME / "venvs"
REPOS_DIR.mkdir(parents=True, exist_ok=True)
VENVS_DIR.mkdir(parents=True, exist_ok=True)

# Each bot uses its own token and its own private Flask port, if it starts Flask.
BOTS = [
    {
        "key": "ultra_reward",
        "name": "Ultra Reward",
        "repo": "https://github.com/crazy-code-craze/Ultra-Reward.git",
        "branch": "main",
        "token_env": "ultra-rewards",
        "entry_env": "ULTRA_REWARD_ENTRYPOINT",
        "port": "18101",
        "crash_webhook_env": "ULTRA_REWARD_CRASH_WEBHOOK",
    },
    {
        "key": "server_police",
        "name": "Server-Police",
        "repo": "https://github.com/crazy-code-craze/server-police.git",
        "branch": "main",
        "token_env": "server-police",
        "entry_env": "SERVER_POLICE_ENTRYPOINT",
        "port": "18102",
        "crash_webhook_env": "SERVER_POLICE_CRASH_WEBHOOK",
    },
    {
        "key": "server_infinity",
        "name": "Server-Infinity",
        "repo": "https://github.com/crazy-code-craze/Server-infinity.git",
        "branch": "main",
        "token_env": "server-infinity",
        "entry_env": "SERVER_INFINITY_ENTRYPOINT",
        "port": "18103",
        "crash_webhook_env": "SERVER_INFINITY_CRASH_WEBHOOK",
    },
    {
        "key": "logger",
        "name": "Logger",
        "repo": "https://github.com/crazy-code-craze/logger.git",
        "branch": "main",
        "token_env": "logger",
        "entry_env": "LOGGER_ENTRYPOINT",
        "port": "18104",
        "crash_webhook_env": "LOGGER_CRASH_WEBHOOK",
    },
]

app = Flask("discord-bot-hub")
supervisor: "Supervisor | None" = None


@app.get("/")
@app.get("/health")
def health() -> Any:
    return jsonify({"service": "Discord Bot Hub", "status": "online", "bots": supervisor.statuses() if supervisor else {}})


def run_health_server() -> None:
    # Only the hub listens on Render's public PORT.
    app.run(host="0.0.0.0", port=PUBLIC_PORT, debug=False, use_reloader=False, threaded=True)


def run_git(repo_dir: Path, *args: str, timeout: int = 90) -> subprocess.CompletedProcess[str]:
    return subprocess.run(
        ["git", "-C", str(repo_dir), *args],
        capture_output=True,
        text=True,
        timeout=timeout,
        check=False,
    )


def send_crash_alert(bot: dict[str, str], error: str) -> tuple[bool, float]:
    """Send one crash alert to this bot's webhook; return (sent, retry_delay)."""
    webhook_env = bot.get("crash_webhook_env", "")
    webhook_url = os.getenv(webhook_env, "").strip() if webhook_env else ""

    if not webhook_url:
        log.warning(
            "Crash alert not sent for %s: set Render environment variable %s",
            bot["name"],
            webhook_env or "<not configured>",
        )
        return False, float(CRASH_ALERT_COOLDOWN_SECONDS)

    details = (error or "No exit details were captured.").strip()
    if len(details) > 1000:
        details = details[:997] + "..."

    payload = {
        "username": "Bot Crash Monitor",
        "allowed_mentions": {"parse": []},
        "embeds": [
            {
                "title": f"🚨 {bot['name']} exited unexpectedly",
                "description": (
                    "The launcher detected that this bot process stopped. "
                    "It will attempt to restart the bot automatically."
                ),
                "color": 15158332,
                "fields": [
                    {"name": "Exit details", "value": details, "inline": False},
                    {
                        "name": "Next step",
                        "value": f"Automatic restart is scheduled after {RESTART_DELAY_SECONDS} seconds.",
                        "inline": False,
                    },
                ],
                "timestamp": datetime.now(timezone.utc).isoformat(),
            }
        ],
    }

    request = urllib.request.Request(
        webhook_url,
        data=json.dumps(payload).encode("utf-8"),
        headers={"Content-Type": "application/json"},
        method="POST",
    )

    try:
        with urllib.request.urlopen(request, timeout=10) as response:
            log.info(
                "Crash alert sent for %s (HTTP %s)",
                bot["name"],
                response.status,
            )
            return True, 0.0
    except urllib.error.HTTPError as exc:
        response_text = exc.read(500).decode("utf-8", errors="replace")
        retry_header = exc.headers.get("Retry-After") or exc.headers.get("X-RateLimit-Reset-After")
        retry_delay = float(CRASH_ALERT_COOLDOWN_SECONDS)
        if retry_header:
            try:
                retry_delay = max(retry_delay, float(retry_header) + 5.0)
            except (TypeError, ValueError):
                pass
        log.error(
            "Discord rejected crash alert for %s (HTTP %s; retry in at least %.0f seconds): %s",
            bot["name"],
            exc.code,
            retry_delay,
            response_text,
        )
        return False, retry_delay
    except Exception as exc:
        log.error("Could not send crash alert for %s: %s", bot["name"], exc)
        return False, float(CRASH_ALERT_COOLDOWN_SECONDS)


class Supervisor:
    def __init__(self) -> None:
        self.stop_event = threading.Event()
        # Limit simultaneous pip installs so a small Render instance is not overloaded.
        self.install_semaphore = threading.BoundedSemaphore(2)
        self.states: dict[str, dict[str, Any]] = {
            bot["key"]: {
                "sha": None,
                "process": None,
                "status": "checking_repository",
                "error": None,
                "retry_at": 0.0,
                "process_started_at": 0.0,
                "starting": False,
                "crash_alert_sent": False,
                "crash_alert_sending": False,
                "crash_alert_next_attempt": 0.0,
            }
            for bot in BOTS
        }

    def statuses(self) -> dict[str, dict[str, Any]]:
        result = {}
        for bot in BOTS:
            state = self.states[bot["key"]]
            process = state["process"]
            result[bot["key"]] = {
                "name": bot["name"],
                "status": state["status"],
                "starting": bool(state.get("starting")),
                "commit": (state["sha"] or "")[:12] or None,
                "pid": process.pid if process and process.poll() is None else None,
                "error": state["error"],
            }
        return result

    def stop_bot(self, bot: dict[str, str]) -> None:
        state = self.states[bot["key"]]
        process = state["process"]
        if process is None:
            return
        if process.poll() is None:
            log.info("Stopping %s (PID %s)", bot["name"], process.pid)
            process.terminate()
            try:
                process.wait(timeout=SHUTDOWN_GRACE_SECONDS)
            except subprocess.TimeoutExpired:
                process.kill()
                process.wait(timeout=5)
        state["process"] = None

    def update_checkout(self, bot: dict[str, str]) -> None:
        key = bot["key"]
        state = self.states[key]
        repo_dir = REPOS_DIR / key

        if not (repo_dir / ".git").exists():
            repo_dir.mkdir(parents=True, exist_ok=True)
            init = subprocess.run(["git", "init", str(repo_dir)], capture_output=True, text=True, timeout=30)
            if init.returncode != 0:
                raise RuntimeError(init.stderr[-2000:])
            remote = run_git(repo_dir, "remote", "add", "origin", bot["repo"])
            if remote.returncode != 0:
                raise RuntimeError(remote.stderr[-2000:])

        # ls-remote detects pushes without cloning the repositories into the launcher repo.
        check = subprocess.run(
            ["git", "ls-remote", "--heads", bot["repo"], f"refs/heads/{bot['branch']}"],
            capture_output=True,
            text=True,
            timeout=45,
        )
        if check.returncode != 0:
            raise RuntimeError((check.stderr or check.stdout)[-2000:])

        fields = check.stdout.strip().split()
        if not fields:
            if state["sha"] is None:
                state["status"] = "waiting_for_first_commit"
                state["error"] = None
            return  # Empty repo: keep monitoring until its first push.

        remote_sha = fields[0]
        if remote_sha == state["sha"]:
            return

        # Do not replace files while this bot's startup worker is reading/installing them.
        # The next repository poll will pick up the commit.
        if state.get("starting"):
            log.info("Deferring update for %s until its startup finishes", bot["name"])
            return

        log.info("New commit for %s: %s", bot["name"], remote_sha[:12])
        self.stop_bot(bot)

        fetch = run_git(repo_dir, "fetch", "--depth=1", "origin", bot["branch"], timeout=180)
        if fetch.returncode != 0:
            raise RuntimeError((fetch.stderr or fetch.stdout)[-3000:])

        reset = run_git(repo_dir, "reset", "--hard", remote_sha)
        if reset.returncode != 0:
            raise RuntimeError((reset.stderr or reset.stdout)[-3000:])
        run_git(repo_dir, "clean", "-fdx")

        state["sha"] = remote_sha
        state["status"] = "code_updated"
        state["error"] = None
        state["retry_at"] = 0.0

    def find_entrypoint(self, bot: dict[str, str]) -> Path | None:
        repo_dir = REPOS_DIR / bot["key"]
        override = os.getenv(bot["entry_env"], "").strip()
        if override:
            candidate = (repo_dir / override).resolve()
            if not candidate.is_relative_to(repo_dir.resolve()):
                raise ValueError(f"{bot['entry_env']} must point inside the repository")
            if not candidate.is_file() or candidate.suffix.lower() != ".py":
                raise FileNotFoundError(f"Python entrypoint not found: {override}")
            return candidate

        ignored = {".git", ".venv", "venv", "__pycache__", "tests", "test"}
        matches: list[Path] = []
        for path in sorted(repo_dir.rglob("*.py")):
            if any(part.lower() in ignored for part in path.relative_to(repo_dir).parts):
                continue
            try:
                source = path.read_text(encoding="utf-8", errors="ignore")
            except OSError:
                continue
            has_discord_import = re.search(r"(?m)^\s*(?:import\s+discord\b|from\s+discord\b)", source)
            has_run_call = re.search(r"\b(?:bot|client)\.run\s*\(", source)
            if has_discord_import and has_run_call:
                matches.append(path)

        for preferred in ("main.py", "bot.py", "server-infinity.py"):
            for path in matches:
                if path.name.lower() == preferred:
                    return path
        if len(matches) == 1:
            return matches[0]
        if len(matches) > 1:
            paths = ", ".join(str(p.relative_to(repo_dir)) for p in matches)
            raise RuntimeError(f"Multiple bot entrypoints found ({paths}); set {bot['entry_env']}.")
        return None

    def python_for_bot(self, bot: dict[str, str]) -> Path:
        repo_dir = REPOS_DIR / bot["key"]
        env_dir = VENVS_DIR / bot["key"]
        python = env_dir / "bin" / "python"
        requirements = repo_dir / "requirements.txt"
        requirement_text = requirements.read_text(encoding="utf-8") if requirements.is_file() else ""
        fingerprint = hashlib.sha256(("discord.py\nFlask\n" + requirement_text).encode()).hexdigest()
        marker = env_dir / ".requirements-sha256"

        if not python.is_file() or not marker.is_file() or marker.read_text().strip() != fingerprint:
            log.info("Installing Python environment for %s", bot["name"])
            if env_dir.exists():
                shutil.rmtree(env_dir)
            venv.EnvBuilder(with_pip=True, clear=True).create(env_dir)
            commands = [[str(python), "-m", "pip", "install", "--disable-pip-version-check", "discord.py", "Flask"]]
            if requirements.is_file() and requirement_text.strip():
                commands.append([str(python), "-m", "pip", "install", "--disable-pip-version-check", "-r", str(requirements)])
            for command in commands:
                result = subprocess.run(command, capture_output=True, text=True, timeout=900)
                if result.returncode != 0:
                    raise RuntimeError((result.stderr or result.stdout)[-4000:])
            marker.write_text(fingerprint, encoding="utf-8")
        return python

    def _start_bot_worker(self, bot: dict[str, str], token: str) -> None:
        """Prepare one bot and launch it without blocking the supervisor loop."""
        state = self.states[bot["key"]]
        try:
            entrypoint = self.find_entrypoint(bot)
            if entrypoint is None:
                state["status"] = "waiting_for_bot_file"
                state["error"] = "No Python file with discord import and bot.run()/client.run() found yet"
                state["retry_at"] = time.monotonic() + 30
                return

            # At most two environments install at once to balance speed and Render memory.
            with self.install_semaphore:
                if self.stop_event.is_set():
                    return
                python = self.python_for_bot(bot)

            if self.stop_event.is_set():
                return

            child_env = os.environ.copy()
            for other_bot in BOTS:
                child_env.pop(other_bot["token_env"], None)
            child_env["DISCORD_TOKEN"] = token
            child_env["PORT"] = bot["port"]
            child_env["PYTHONUNBUFFERED"] = "1"
            child_env["BOT_NAME"] = bot["name"]

            process = subprocess.Popen(
                [str(python), str(entrypoint)],
                cwd=str(REPOS_DIR / bot["key"]),
                env=child_env,
                stdin=subprocess.DEVNULL,
            )
            state["process"] = process
            state["process_started_at"] = time.monotonic()
            state["status"] = "running"
            state["error"] = None
            state["retry_at"] = 0.0
            log.info("Started %s (PID %s)", bot["name"], process.pid)
        except Exception as exc:
            state["status"] = "startup_error"
            state["error"] = str(exc)[-3000:]
            state["retry_at"] = time.monotonic() + 30
            log.exception("Could not start %s", bot["name"])
        finally:
            state["starting"] = False

    def start_bot_if_ready(self, bot: dict[str, str]) -> None:
        state = self.states[bot["key"]]
        now = time.monotonic()
        if (
            state["process"] is not None
            or state.get("starting")
            or now < state["retry_at"]
            or state["sha"] is None
        ):
            return

        token = os.getenv(bot["token_env"], "").strip()
        if not token:
            state["status"] = "waiting_for_token"
            state["error"] = f"Set the Render secret {bot['token_env']}"
            state["retry_at"] = now + 30
            return

        state["starting"] = True
        state["status"] = "starting"
        state["error"] = None
        threading.Thread(
            target=self._start_bot_worker,
            args=(bot, token),
            name=f"start-{bot['key']}",
            daemon=True,
        ).start()

    def _send_crash_alert_background(
        self, bot: dict[str, str], state: dict[str, Any], error: str
    ) -> None:
        """Send webhook alerts off the supervisor thread so restarts are not delayed."""
        try:
            sent, retry_delay = send_crash_alert(bot, error)
            if sent:
                state["crash_alert_sent"] = True
            else:
                state["crash_alert_next_attempt"] = time.monotonic() + retry_delay
        except Exception:
            log.exception("Unexpected crash-alert worker failure for %s", bot["name"])
            state["crash_alert_next_attempt"] = time.monotonic() + CRASH_ALERT_COOLDOWN_SECONDS
        finally:
            state["crash_alert_sending"] = False

    def run(self) -> None:
        next_repo_check = 0.0
        try:
            while not self.stop_event.is_set():
                now = time.monotonic()
                if now >= next_repo_check:
                    for bot in BOTS:
                        try:
                            self.update_checkout(bot)
                        except Exception as exc:
                            state = self.states[bot["key"]]
                            state["error"] = str(exc)[-3000:]
                            if state["process"] is None:
                                state["status"] = "repository_error"
                            log.exception("Repository check failed for %s", bot["name"])
                    next_repo_check = now + POLL_SECONDS

                for bot in BOTS:
                    state = self.states[bot["key"]]
                    process = state["process"]
                    if process is not None and process.poll() is not None:
                        exit_code = process.returncode
                        state["process"] = None
                        state["status"] = "restarting"
                        state["error"] = f"Process exited with code {exit_code}"
                        state["retry_at"] = time.monotonic() + RESTART_DELAY_SECONDS
                        log.error("%s exited with code %s", bot["name"], exit_code)

                        # Consider the incident recovered only after a sustained
                        # run. This prevents repeated alerts during a crash loop.
                        crashed_at = time.monotonic()
                        uptime = crashed_at - state.get("process_started_at", crashed_at)
                        state["process_started_at"] = 0.0
                        if uptime >= RECOVERY_RESET_SECONDS:
                            state["crash_alert_sent"] = False
                            state["crash_alert_next_attempt"] = 0.0

                        if state["crash_alert_sent"]:
                            log.info("Crash alert already sent for this %s incident; suppressing duplicate", bot["name"])
                        elif state.get("crash_alert_sending"):
                            log.debug("Crash alert for %s is already being sent", bot["name"])
                        elif crashed_at < state["crash_alert_next_attempt"]:
                            remaining = state["crash_alert_next_attempt"] - crashed_at
                            log.info("Crash alert for %s is rate-limited; next attempt in %.0f seconds", bot["name"], remaining)
                        else:
                            state["crash_alert_sending"] = True
                            threading.Thread(
                                target=self._send_crash_alert_background,
                                args=(bot, state, state["error"]),
                                name=f"crash-alert-{bot['key']}",
                                daemon=True,
                            ).start()
                    self.start_bot_if_ready(bot)

                self.stop_event.wait(HEARTBEAT_SECONDS)
        finally:
            for bot in BOTS:
                self.stop_bot(bot)

    def request_shutdown(self, signum: int, frame: Any) -> None:
        log.info("Received shutdown signal %s", signum)
        self.stop_event.set()


def main() -> None:
    """Bind Render's HTTP port before starting the bot supervisor."""
    global supervisor
    supervisor = Supervisor()

    # Bind synchronously before doing GitHub work or launching child processes.
    try:
        server = make_server("0.0.0.0", PUBLIC_PORT, app, threaded=True)
    except Exception:
        log.exception("Could not bind the health server on port %s", PUBLIC_PORT)
        raise

    def handle_shutdown(signum: int, frame: Any) -> None:
        log.info("Received shutdown signal %s", signum)
        supervisor.stop_event.set()
        # shutdown() must run outside the thread executing serve_forever().
        threading.Thread(
            target=server.shutdown,
            name="http-shutdown",
            daemon=True,
        ).start()

    signal.signal(signal.SIGTERM, handle_shutdown)
    signal.signal(signal.SIGINT, handle_shutdown)

    supervisor_thread = threading.Thread(
        target=supervisor.run,
        name="bot-supervisor",
        daemon=True,
    )
    supervisor_thread.start()

    log.info("Health server listening on 0.0.0.0:%s", PUBLIC_PORT)
    log.info("Bot hub running; checking GitHub repositories every %s seconds", POLL_SECONDS)

    try:
        server.serve_forever()
    except KeyboardInterrupt:
        log.info("Keyboard interrupt received; shutting down")
    finally:
        supervisor.stop_event.set()
        supervisor_thread.join(timeout=SHUTDOWN_GRACE_SECONDS + 8)
        for bot in BOTS:
            supervisor.stop_bot(bot)
        server.server_close()
        log.info("Bot hub shutdown complete")


if __name__ == "__main__":
    main()
