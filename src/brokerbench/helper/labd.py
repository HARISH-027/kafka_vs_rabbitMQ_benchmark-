#!/usr/bin/env python3
"""Host-side helper. The only component that talks to Docker, and it runs as you, not as root.

It listens on a private UNIX socket that only the runner container can see, and it can act on
exactly two containers: this project's Kafka and RabbitMQ brokers. It also reads the cgroup,
disk, network and host figures that a container cannot see for itself. Standard library only.

Usage: labd.py PROJECT_ROOT
"""

from __future__ import annotations

import json
import os
import shutil
import socketserver
import subprocess
import sys
import threading
import time
from collections.abc import Callable
from http.server import BaseHTTPRequestHandler
from pathlib import Path

BROKERS = ("kafka", "rabbitmq")
COMPONENTS = (*BROKERS, "generator", "workers", "runner", "api", "prometheus")
CGROUPS = Path("/sys/fs/cgroup/system.slice")
GPU_INTERVAL_S = 10
DISK_INTERVAL_S = 2


def read_env(root: Path) -> dict[str, str]:
    lines = (root / ".env").read_text().splitlines()
    return dict(line.split("=", 1) for line in lines if "=" in line and not line.startswith("#"))


def read_pairs(path: Path) -> dict[str, int]:
    """Parse "key value" files such as cpu.stat and memory.stat."""
    pairs = (line.split() for line in path.read_text().splitlines())
    return {p[0]: int(p[1]) for p in pairs if len(p) == 2}


def read_limit(path: Path) -> int | None:
    text = path.read_text().strip()
    return None if text == "max" else int(text)


def pressure(path: Path) -> float | None:
    """The "some avg10" stall percentage."""
    try:
        return float(path.read_text().split("avg10=")[1].split()[0])
    except (OSError, IndexError):
        return None


def docker(*args: str) -> str:
    result = subprocess.run(
        ["docker", *args], capture_output=True, text=True, timeout=90, check=False
    )
    if result.returncode:
        raise RuntimeError(result.stderr.strip()[-300:])
    return result.stdout.strip()


class Containers:
    """Start, stop and reset the two brokers. Every name comes from the fixed allowlist."""

    def __init__(self, root: Path, env: dict[str, str]) -> None:
        self._root = root
        self._env = env
        self._project = env["BROKERBENCH_PROJECT"]

    def name(self, component: str) -> str:
        if component not in COMPONENTS:
            raise ValueError(f"unknown component {component}")
        return f"{self._project}-{component}"

    def inspect(self, component: str) -> tuple[str, int] | None:
        """(container id, main pid) when it is running and belongs to this project."""
        template = '{{.Id}} {{.State.Pid}} {{index .Config.Labels "com.docker.compose.project"}}'
        try:
            identity, pid, project = docker("inspect", "-f", template, self.name(component)).split()
        except (RuntimeError, ValueError):
            return None
        if project != self._project:
            raise PermissionError(f"{component} belongs to another project")
        return (identity, int(pid)) if int(pid) else None

    def _broker(self, component: str) -> str:
        if component not in BROKERS:
            raise PermissionError("only the lab brokers can be controlled")
        if (
            docker(
                "inspect",
                "-f",
                '{{index .Config.Labels "com.docker.compose.project"}}',
                self.name(component),
            )
            != self._project
        ):
            raise PermissionError(f"{component} belongs to another project")
        return self.name(component)

    def start(self, component: str) -> None:
        docker("start", self._broker(component))

    def stop(self, component: str) -> None:
        docker("stop", "-t", "30", self._broker(component))

    def restart(self, component: str) -> None:
        docker("restart", "-t", "10", self._broker(component))

    def reset(self, component: str) -> None:
        """Stop the broker and empty its lab data directory, so each trial starts equal."""
        self.stop(component)
        data = (self._root / "data" / component).resolve()
        if data.parent != (self._root / "data").resolve():
            raise PermissionError("refusing to clear a directory outside the lab")
        for entry in data.iterdir():
            shutil.rmtree(entry) if entry.is_dir() and not entry.is_symlink() else entry.unlink()

    def profile(self, mode: str) -> None:
        """Isolated: both brokers use the same cores. Live: separate cores, smaller workers."""
        live = mode == "live"
        cores = self._env["BB_BROKER_CPUS_LIVE" if live else "BB_BROKER_CPUS"]
        docker("update", "--cpuset-cpus", cores, self._broker("rabbitmq"))
        docker("update", "--cpus", "4" if live else "6", self.name("workers"))


class Sampler:
    """Reads kernel counters. Nothing here needs more than ordinary user rights."""

    def __init__(self, root: Path, containers: Containers) -> None:
        self._root = root
        self._containers = containers
        self._identities: dict[str, tuple[str, int] | None] = {}
        self._slow: dict[str, object] = {"disk": {}, "gpu": None, "gpu_reason": "starting"}
        for job, interval in ((self._scan_disk, DISK_INTERVAL_S), (self._scan_gpu, GPU_INTERVAL_S)):
            threading.Thread(target=self._repeat, args=(job, interval), daemon=True).start()

    @staticmethod
    def _repeat(job: Callable[[], None], interval: float) -> None:
        while True:
            try:
                job()
            except Exception as error:
                print(f"{job.__name__}: {error}", file=sys.stderr, flush=True)
            time.sleep(interval)

    def sample(self) -> dict[str, object]:
        return {
            "monotonic_ns": time.monotonic_ns(),
            "containers": {c: self._container(c) for c in COMPONENTS},
            "host": self._host(),
            **self._slow,
        }

    def forget(self) -> None:
        self._identities.clear()

    def _container(self, component: str) -> dict[str, object] | None:
        for _ in range(2):  # the second pass handles a container that was just replaced
            if self._identities.get(component) is None:
                self._identities[component] = self._containers.inspect(component)
            identity = self._identities[component]
            if identity is None:
                return None
            try:
                return self._cgroup(*identity)
            except FileNotFoundError:
                self._identities[component] = None
        return None

    def _cgroup(self, container: str, pid: int) -> dict[str, object]:
        group = CGROUPS / f"docker-{container}.scope"
        cpu, memory = read_pairs(group / "cpu.stat"), read_pairs(group / "memory.stat")
        quota, period = (group / "cpu.max").read_text().split()
        return {
            "cpu_usec": cpu["usage_usec"],
            "throttled_usec": cpu.get("throttled_usec", 0),
            "cpu_limit": None if quota == "max" else int(quota) / int(period),
            "cpuset": (group / "cpuset.cpus.effective").read_text().strip(),
            "memory": int((group / "memory.current").read_text()),
            "memory_limit": read_limit(group / "memory.max"),
            "anon": memory["anon"],
            "file": memory["file"],
            "kernel": memory.get("kernel"),
            "inactive_file": memory["inactive_file"],
            "memory_pressure": pressure(group / "memory.pressure"),
            **self._io(group),
            **self._network(pid),
        }

    def _io(self, group: Path) -> dict[str, int]:
        """Block I/O on the disk that holds the data directories only."""
        device = os.stat(self._root).st_dev
        # cgroup counters are per whole disk; partitions share the major number on this host.
        prefix = f"{os.major(device)}:"
        totals = {"rbytes": 0, "wbytes": 0, "rios": 0, "wios": 0}
        for line in (group / "io.stat").read_text().splitlines():
            name, *fields = line.split()
            if name.startswith(prefix):
                for item in fields:
                    key, value = item.split("=")
                    if key in totals:
                        totals[key] += int(value)
        return totals

    @staticmethod
    def _network(pid: int) -> dict[str, int | None]:
        try:
            lines = Path(f"/proc/{pid}/net/dev").read_text().splitlines()[2:]
        except OSError:
            return {"rx_bytes": None, "tx_bytes": None}
        received = sent = 0
        for line in lines:
            name, fields = line.split(":")
            if name.strip() != "lo":
                numbers = fields.split()
                received, sent = received + int(numbers[0]), sent + int(numbers[8])
        return {"rx_bytes": received, "tx_bytes": sent}

    def _host(self) -> dict[str, object]:
        cpu = [int(v) for v in Path("/proc/stat").read_text().split("\n", 1)[0].split()[1:9]]
        memory = {
            line.split(":")[0]: int(line.split()[1]) * 1024
            for line in Path("/proc/meminfo").read_text().splitlines()
        }
        swap = read_pairs(Path("/proc/vmstat"))
        disk = shutil.disk_usage(self._root)
        return {
            "cpu_busy_ticks": sum(cpu) - cpu[3] - cpu[4],
            "cpu_total_ticks": sum(cpu),
            "memory_total": memory["MemTotal"],
            "memory_available": memory["MemAvailable"],
            "swap_in_pages": swap["pswpin"],
            "swap_out_pages": swap["pswpout"],
            "io_pressure": pressure(Path("/proc/pressure/io")),
            "cpu_pressure": pressure(Path("/proc/pressure/cpu")),
            "disk_free": disk.free,
            "disk_total": disk.total,
        }

    def _scan_disk(self) -> None:
        usage = {b: self._folder_size(self._root / "data" / b) for b in BROKERS}
        usage["results"] = self._folder_size(self._root / "results")
        self._slow["disk"] = {**usage, "scanned_ns": time.monotonic_ns()}

    @staticmethod
    def _folder_size(folder: Path) -> dict[str, int]:
        allocated = apparent = 0
        for parent, _, files in os.walk(folder):
            for name in files:
                try:
                    info = os.lstat(os.path.join(parent, name))
                except FileNotFoundError:
                    continue  # deleted between listing and reading
                allocated += info.st_blocks * 512
                apparent += info.st_size
        return {"allocated": allocated, "apparent": apparent}

    def _scan_gpu(self) -> None:
        """Aggregate device context only; the lab has no GPU access."""
        query = "utilization.gpu,memory.used,memory.total,temperature.gpu,name"
        result = subprocess.run(
            ["nvidia-smi", f"--query-gpu={query}", "--format=csv,noheader,nounits"],
            capture_output=True,
            text=True,
            timeout=5,
            check=True,
        )
        used, memory, total, heat, name = result.stdout.splitlines()[0].split(", ")
        self._slow["gpu"] = {
            "name": name,
            "utilization_pct": float(used),
            "memory_used_mib": float(memory),
            "memory_total_mib": float(total),
            "temperature_c": float(heat),
        }
        self._slow["gpu_reason"] = None

    def info(self) -> dict[str, object]:
        """Hardware and version facts for the reproducibility manifest."""
        cpu = next(
            line.split(":")[1].strip()
            for line in Path("/proc/cpuinfo").read_text().splitlines()
            if line.startswith("model name")
        )
        images = {
            c: docker("inspect", "-f", "{{.Config.Image}} {{.Image}}", self._containers.name(c))
            for c in BROKERS
        }
        git = subprocess.run(
            ["git", "-C", str(self._root), "describe", "--always", "--dirty"],
            capture_output=True,
            text=True,
            check=False,
        )
        return {
            "cpu_model": cpu,
            "cpu_threads": os.cpu_count(),
            "kernel": os.uname().release,
            "memory_total": self._host()["memory_total"],
            "filesystem": "ext4 on SSD (/home)",
            "docker": docker("version", "-f", "{{.Server.Version}}"),
            "images": images,
            "revision": git.stdout.strip() or "uncommitted",
        }


class Handler(BaseHTTPRequestHandler):
    containers: Containers
    sampler: Sampler

    def do_GET(self) -> None:
        self._answer({"/sample": self.sampler.sample, "/info": self.sampler.info}.get(self.path))

    def do_POST(self) -> None:
        """/broker/{start|stop|restart|reset}/{kafka|rabbitmq} or /profile/{isolated|live}"""
        self._answer(self._action(self.path.strip("/").split("/")))

    def _action(self, parts: list[str]) -> Callable[[], object] | None:
        match parts:
            case ["broker", ("start" | "stop" | "restart" | "reset") as verb, target]:
                return lambda: self._control(verb, target)
            case ["profile", ("isolated" | "live") as mode]:
                return lambda: self.containers.profile(mode)
        return None

    def _control(self, verb: str, target: str) -> None:
        getattr(self.containers, verb)(target)
        self.sampler.forget()

    def _answer(self, work: Callable[[], object] | None) -> None:
        if work is None:
            return self._send(404, {"error": "not found"})
        try:
            self._send(200, work() or {"ok": True})
        except Exception as error:
            self._send(500, {"error": str(error)})

    def _send(self, status: int, body: object) -> None:
        raw = json.dumps(body).encode()
        self.send_response(status)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(raw)))
        self.end_headers()
        self.wfile.write(raw)

    def log_message(self, *_args: object) -> None:
        """Quiet: one sample per second would flood the log."""

    def address_string(self) -> str:
        return "runner"


class Server(socketserver.ThreadingMixIn, socketserver.UnixStreamServer):
    daemon_threads = True


def main() -> None:
    root = Path(sys.argv[1]).resolve()
    env = read_env(root)
    Handler.containers = Containers(root, env)
    Handler.sampler = Sampler(root, Handler.containers)
    socket_path = root / "run" / "helper.sock"
    socket_path.unlink(missing_ok=True)
    with Server(str(socket_path), Handler) as server:
        socket_path.chmod(0o600)
        server.serve_forever()


if __name__ == "__main__":
    main()
