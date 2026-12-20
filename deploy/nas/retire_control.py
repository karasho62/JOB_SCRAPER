"""Retire only the incompatible NAS timer when rolling back to a pre-control build."""

from __future__ import annotations

import argparse
import json
import urllib.error
import urllib.request
from uuid import UUID


def retire(api: str, *, apply: bool) -> None:
    opener = urllib.request.build_opener(urllib.request.ProxyHandler({}))
    lookup = f"{api}/deployments/name/nas-control-flow/nas-control"
    try:
        with opener.open(lookup, timeout=5) as response:
            row = json.load(response)
    except urllib.error.HTTPError as exc:
        if exc.code == 404:
            return
        raise
    timers = row.get("schedules")
    if not isinstance(row.get("paused"), bool) or not isinstance(timers, list) or len(timers) > 1:
        raise RuntimeError("Cannot verify NAS control timer inventory")
    if not timers:
        return
    print("[rollback] Removing the incompatible NAS timer, retaining its pause state.")
    if not apply:
        return
    # Preserve intentional inactivity across the next compatible registration.
    paused = row["paused"] or timers[0].get("active") is not True
    request = urllib.request.Request(
        f"{api}/deployments/{UUID(row['id'])}",
        method="PATCH",
        data=json.dumps({"schedules": [], "paused": paused}).encode(),
        headers={"Content-Type": "application/json"},
    )
    with opener.open(request, timeout=5):
        pass
    with opener.open(lookup, timeout=5) as response:
        updated = json.load(response)
    if updated.get("schedules") != [] or updated.get("paused") is not paused:
        raise RuntimeError("NAS control timer retirement not confirmed")


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    group = parser.add_mutually_exclusive_group(required=True)
    group.add_argument("--apply", action="store_true")
    group.add_argument("--preview", action="store_true")
    retire("http://127.0.0.1:4200/api", apply=parser.parse_args().apply)
