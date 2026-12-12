"""Maintain one authenticated SSH connection shared by the existing read-only collectors."""
import os
from pathlib import Path
import re
import subprocess
import sys
import time

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from scripts.refresh_training_monitor import observer_ssh_options


def master_routes(target, port, identity, socket, relay=None, relay_port=None):
    options, guard = observer_ssh_options(target, port, identity)
    if not guard or not socket.is_absolute():
        raise ValueError("transport requires an instance-bound observer profile and private socket")
    host = target.rsplit("@", 1)[1]
    master = [options[0], "-N", "-M", "-S", str(socket), "-o", "ControlPersist=no",
              "-o", f"HostKeyAlias=[{host}]:{port}"]
    routes = [("direct", [*master, *options[1:], target])]
    if relay or relay_port:
        if (not relay or not re.fullmatch(r"[A-Za-z0-9.-]+", relay)
                or not relay_port or not 1 <= int(relay_port) <= 65535):
            raise ValueError("invalid enrolled SSH relay")
        # Keep the original profile and pinned key when using the provider's TCP relay.
        relay_options = options[1:].copy()
        relay_options[relay_options.index("-p")+1] = str(relay_port)
        routes.append(("relay", [*master, "-o", f"HostName={relay}", *relay_options, target]))
    return routes


def main():
    env = os.environ
    directory = Path(env["RUNTIME_DIRECTORY"])
    if directory.stat().st_uid != os.geteuid() or directory.stat().st_mode & 0o077:
        raise ValueError("observer socket directory must be private and owned by this service")
    routes = master_routes(env["STOCKAGENT_TRAINING_MONITOR_SSH_TARGET"], int(env["STOCKAGENT_TRAINING_MONITOR_SSH_PORT"]),
        Path(env["STOCKAGENT_TRAINING_MONITOR_SSH_IDENTITY"]), directory/"connection",
        env.get("STOCKAGENT_TRAINING_OBSERVER_RELAY"), env.get("STOCKAGENT_TRAINING_OBSERVER_RELAY_PORT"))
    while True:
        for label, args in routes:
            print(f"Connecting through the enrolled {label} route", flush=True)
            result = subprocess.run(args, stdin=subprocess.DEVNULL)
            print(f"{label} transport exited with status {result.returncode}", flush=True)
        time.sleep(2)


if __name__=="__main__":
    main()
