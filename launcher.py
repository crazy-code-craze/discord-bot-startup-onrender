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

logging.basicConfig(
    level=os.getenv("LOG_LEVEL", "INFO").upper(),
    format="%(asctime)s %(levelname)s [BOT-HUB] %(message)s",
)
log = logging.getLogger("bot-hub")

# The repositories are checked every 60 seconds by default.
POLL_SECONDS = max(15, int(os.getenv("BOT_POLL_SECONDS", "60")))
HEARTBEAT_SECONDS = 5
RESTART_DELAY_SECONDS = max(3, int(os.getenv("BOT_RESTART_DELAY_SECONDS", "5")))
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
