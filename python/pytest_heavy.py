"""Opt-in pytest controller plugin for the heavy CPU queue."""

import json
import os
import socket
import sys


def pytest_configure(config):
    """Acquire a CPU lease before running tests or spawning xdist workers."""
    if hasattr(config, "workerinput") or os.environ.get("HEAVY_OFF") == "1" or "HEAVY_JOB" in os.environ:
        return

    options = config.option
    workers = getattr(options, "numprocesses", None)
    amount = workers if isinstance(workers, int) and workers > 0 else 1
    maximum = getattr(options, "maxprocesses", None)
    if isinstance(maximum, int) and maximum > 0:
        amount = min(amount, maximum)

    path = os.environ.get("HEAVY_SOCKET") or f"/tmp/heavy-{os.getuid()}/broker.sock"
    session = (os.environ.get("CLAUDE_CODE_SESSION_ID") or os.environ.get("CODEX_THREAD_ID")
               or f"pid:{os.getppid()}")
    request = {
        "type": "acquire", "budget": "cpu", "amount": amount, "session": session,
        "label": "pytest", "cwd": os.getcwd(), "cmd": " ".join(sys.argv), "pid": os.getpid(),
    }
    lease = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
    try:
        lease.settimeout(2)
        lease.connect(path)
        lease.sendall((json.dumps(request) + "\n").encode())
        with lease.makefile("rb") as replies:
            for line in replies:
                reply = json.loads(line)
                if not isinstance(reply, dict):
                    return
                if reply.get("type") == "queued":
                    lease.settimeout(None)
                    continue
                share = reply.get("amount")
                if reply.get("type") != "granted" or type(share) is not int or share < 1:
                    return
                if isinstance(workers, int) and workers > 0:
                    options.numprocesses = min(amount, share)
                    # xdist expands -n into transport specs before pytest_configure.
                    if hasattr(options, "tx"):
                        options.tx = options.tx[:options.numprocesses]
                config._heavy_lease = lease
                return
    except (OSError, ValueError):
        pass  # Run normally when the broker cannot serve the request.
    finally:
        if getattr(config, "_heavy_lease", None) is not lease:
            lease.close()


def pytest_sessionfinish(session, exitstatus):
    """Retain pytest's exit status until unconfigure releases the lease."""
    if hasattr(session.config, "_heavy_lease"):
        session.config._heavy_exit_status = int(exitstatus)


def pytest_unconfigure(config):
    """Return the CPU lease after the test session has finished."""
    lease = getattr(config, "_heavy_lease", None)
    if lease is None:
        return
    del config._heavy_lease
    release = {"type": "release"}
    if hasattr(config, "_heavy_exit_status"):
        release["exitStatus"] = config._heavy_exit_status
        del config._heavy_exit_status
    with lease:
        try:
            lease.settimeout(2)
            lease.sendall((json.dumps(release) + "\n").encode())
        except OSError:
            pass  # A broker that closed the connection already dropped the lease.
