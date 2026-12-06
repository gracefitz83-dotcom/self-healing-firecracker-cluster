import asyncio
import os
import shutil
import signal
import subprocess
import time
import uuid
from contextlib import asynccontextmanager
from dataclasses import dataclass
from datetime import datetime, timezone
from typing import Dict, List, Optional

import httpx
from fastapi import FastAPI, HTTPException
from pydantic import BaseModel, Field

FIRECRACKER_BIN = os.getenv(
    "FIRECRACKER_BIN",
    os.path.expanduser("~/portfolio/project-1-microvm-engine/bin/firecracker"),
)
KERNEL_PATH = os.getenv(
    "KERNEL_PATH",
    os.path.expanduser("~/portfolio/project-1-microvm-engine/assets/vmlinux.bin"),
)
ROOTFS_PATH = os.getenv(
    "ROOTFS_PATH",
    os.path.expanduser("~/portfolio/project-1-microvm-engine/assets/rootfs.ext4"),
)
WORK_DIR = os.getenv("CLUSTER_WORK_DIR", "/tmp/fc-cluster")
DEFAULT_REPLICAS = int(os.getenv("DESIRED_REPLICAS", "3"))
RECONCILE_INTERVAL_SEC = float(os.getenv("RECONCILE_INTERVAL_SEC", "2.0"))
MAX_CONSECUTIVE_FAILURES = 5


@dataclass
class MicroVMNode:
    vm_id: str
    pid: int
    socket_path: str
    disk_path: str
    log_path: str
    started_at: float
    process: subprocess.Popen
    status: str = "Running"


class ScaleRequest(BaseModel):
    replicas: int = Field(..., ge=0, le=6)


class ClusterSupervisor:
    def __init__(self, desired_replicas: int = DEFAULT_REPLICAS) -> None:
        self.desired_replicas = desired_replicas
        self.nodes: Dict[str, MicroVMNode] = {}
        self.healing_events: List[dict] = []
        self.consecutive_boot_failures = 0
        self.circuit_breaker_open = False
        self.lock = asyncio.Lock()
        self._stop_event = asyncio.Event()
        self._task: Optional[asyncio.Task] = None

    def _cleanup_files(self, socket_path: str, disk_path: str, log_path: str) -> None:
        for path in (socket_path, disk_path, log_path):
            try:
                if os.path.exists(path):
                    os.unlink(path)
            except OSError:
                pass

    def _terminate_node(self, node: MicroVMNode) -> None:
        if node.process.poll() is None:
            node.process.terminate()
            try:
                node.process.wait(timeout=2.0)
            except subprocess.TimeoutExpired:
                node.process.kill()
                node.process.wait(timeout=1.0)
        self._cleanup_files(node.socket_path, node.disk_path, node.log_path)

    async def _boot_microvm(self) -> MicroVMNode:
        os.makedirs(WORK_DIR, exist_ok=True)
        vm_id = f"node-{uuid.uuid4().hex[:6]}"
        socket_path = os.path.join(WORK_DIR, f"{vm_id}.sock")
        disk_path = os.path.join(WORK_DIR, f"{vm_id}.ext4")
        log_path = os.path.join(WORK_DIR, f"{vm_id}.log")

        self._cleanup_files(socket_path, disk_path, log_path)

        # Copy-on-write clone so concurrent microVMs never corrupt a shared ext4 disk
        await asyncio.to_thread(
            subprocess.run,
            ["cp", "--reflink=auto", ROOTFS_PATH, disk_path],
            check=True,
        )

        log_file = open(log_path, "w")
        try:
            proc = subprocess.Popen(
                [FIRECRACKER_BIN, "--api-sock", socket_path],
                stdout=log_file,
                stderr=subprocess.STDOUT,
                start_new_session=True,
            )
        finally:
            log_file.close()

        # Wait for Firecracker Unix socket to appear
        deadline = time.monotonic() + 3.0
        while not os.path.exists(socket_path):
            if proc.poll() is not None:
                self._cleanup_files(socket_path, disk_path, log_path)
                raise RuntimeError(
                    f"Firecracker exited early with code {proc.returncode}"
                )
            if time.monotonic() > deadline:
                proc.kill()
                self._cleanup_files(socket_path, disk_path, log_path)
                raise RuntimeError(f"Timed out waiting for socket {socket_path}")
            await asyncio.sleep(0.05)

        transport = httpx.AsyncHTTPTransport(uds=socket_path)
        try:
            async with httpx.AsyncClient(transport=transport, timeout=3.0) as client:
                r = await client.put(
                    "http://localhost/machine-config",
                    json={"vcpu_count": 1, "mem_size_mib": 128},
                )
                r.raise_for_status()

                r = await client.put(
                    "http://localhost/boot-source",
                    json={
                        "kernel_image_path": KERNEL_PATH,
                        "boot_args": "console=ttyS0 reboot=k panic=1 pci=off",
                    },
                )
                r.raise_for_status()

                r = await client.put(
                    "http://localhost/drives/rootfs",
                    json={
                        "drive_id": "rootfs",
                        "path_on_host": disk_path,
                        "is_root_device": True,
                        "is_read_only": False,
                    },
                )
                r.raise_for_status()

                r = await client.put(
                    "http://localhost/actions",
                    json={"action_type": "InstanceStart"},
                )
                r.raise_for_status()
        except Exception:
            if proc.poll() is None:
                proc.kill()
                proc.wait(timeout=1.0)
            self._cleanup_files(socket_path, disk_path, log_path)
            raise

        return MicroVMNode(
            vm_id=vm_id,
            pid=proc.pid,
            socket_path=socket_path,
            disk_path=disk_path,
            log_path=log_path,
            started_at=time.monotonic(),
            process=proc,
            status="Running",
        )

    async def _probe_node(self, node: MicroVMNode) -> Optional[str]:
        if node.process.poll() is not None:
            return f"Process exited with code {node.process.returncode}"

        transport = httpx.AsyncHTTPTransport(uds=node.socket_path)
        try:
            async with httpx.AsyncClient(transport=transport, timeout=1.5) as client:
                resp = await client.get("http://localhost/")
                if resp.status_code != 200:
                    return f"Control socket returned HTTP {resp.status_code}"
                state = resp.json().get("state")
                if state != "Running":
                    return f"Unexpected microVM state: {state}"
        except Exception as exc:
            return f"Heartbeat probe failed: {exc}"

        return None

    async def reconcile_once(self) -> None:
        async with self.lock:
            dead_records = []

            # 1. Probe all existing microVMs
            for vm_id, node in list(self.nodes.items()):
                failure_reason = await self._probe_node(node)
                if failure_reason is not None:
                    detected_at = time.monotonic()
                    self._terminate_node(node)
                    del self.nodes[vm_id]
                    dead_records.append(
                        {
                            "dead_vm_id": vm_id,
                            "dead_pid": node.pid,
                            "reason": failure_reason,
                            "detected_at": detected_at,
                        }
                    )

            # 2. Scale down if we have more microVMs than desired
            while len(self.nodes) > self.desired_replicas:
                excess_id = next(reversed(self.nodes))
                excess_node = self.nodes.pop(excess_id)
                self._terminate_node(excess_node)

            # 3. Scale up / self-heal if we have fewer microVMs than desired
            while len(self.nodes) < self.desired_replicas:
                if self.circuit_breaker_open:
                    break
                try:
                    new_node = await self._boot_microvm()
                    self.nodes[new_node.vm_id] = new_node
                    self.consecutive_boot_failures = 0

                    if dead_records:
                        dead = dead_records.pop(0)
                        recovery_ms = round(
                            (time.monotonic() - dead["detected_at"]) * 1000, 1
                        )
                        self.healing_events.append(
                            {
                                "timestamp": datetime.now(timezone.utc).isoformat(),
                                "event": "SELF_HEALED",
                                "dead_vm_id": dead["dead_vm_id"],
                                "dead_pid": dead["dead_pid"],
                                "reason": dead["reason"],
                                "replacement_vm_id": new_node.vm_id,
                                "replacement_pid": new_node.pid,
                                "recovery_ms": recovery_ms,
                            }
                        )
                except Exception as exc:
                    self.consecutive_boot_failures += 1
                    self.healing_events.append(
                        {
                            "timestamp": datetime.now(timezone.utc).isoformat(),
                            "event": "BOOT_FAILED",
                            "reason": str(exc),
                            "consecutive_failures": self.consecutive_boot_failures,
                        }
                    )
                    if self.consecutive_boot_failures >= MAX_CONSECUTIVE_FAILURES:
                        self.circuit_breaker_open = True
                    break

    async def run_loop(self) -> None:
        await self.reconcile_once()
        while not self._stop_event.is_set():
            try:
                await asyncio.wait_for(
                    self._stop_event.wait(), timeout=RECONCILE_INTERVAL_SEC
                )
            except asyncio.TimeoutError:
                await self.reconcile_once()

    async def start(self) -> None:
        if os.path.exists(WORK_DIR):
            shutil.rmtree(WORK_DIR, ignore_errors=True)
        os.makedirs(WORK_DIR, exist_ok=True)
        self._task = asyncio.create_task(self.run_loop())

    async def stop(self) -> None:
        self._stop_event.set()
        if self._task is not None:
            await self._task
        async with self.lock:
            for vm_id in list(self.nodes.keys()):
                self._terminate_node(self.nodes.pop(vm_id))
        shutil.rmtree(WORK_DIR, ignore_errors=True)


supervisor = ClusterSupervisor()


@asynccontextmanager
async def lifespan(app: FastAPI):
    await supervisor.start()
    yield
    await supervisor.stop()


app = FastAPI(title="Self-Healing Firecracker Cluster", lifespan=lifespan)


@app.get("/cluster")
async def get_cluster_status():
    async with supervisor.lock:
        now = time.monotonic()
        active_nodes = [
            {
                "vm_id": n.vm_id,
                "pid": n.pid,
                "status": n.status,
                "uptime_sec": round(now - n.started_at, 1),
                "socket": n.socket_path,
            }
            for n in supervisor.nodes.values()
        ]
        healed_count = sum(
            1 for e in supervisor.healing_events if e.get("event") == "SELF_HEALED"
        )
        return {
            "desired_replicas": supervisor.desired_replicas,
            "healthy_replicas": len(active_nodes),
            "circuit_breaker_open": supervisor.circuit_breaker_open,
            "healing_events_total": healed_count,
            "nodes": active_nodes,
            "recent_events": supervisor.healing_events[-10:],
        }


@app.put("/cluster/scale")
async def scale_cluster(req: ScaleRequest):
    async with supervisor.lock:
        supervisor.desired_replicas = req.replicas
        supervisor.circuit_breaker_open = False
        supervisor.consecutive_boot_failures = 0
    await supervisor.reconcile_once()
    return await get_cluster_status()


@app.post("/cluster/chaos/{vm_id}")
async def kill_node_chaos(vm_id: str):
    async with supervisor.lock:
        node = supervisor.nodes.get(vm_id)
        if node is None:
            raise HTTPException(status_code=404, detail=f"Node {vm_id} not found")
        target_pid = node.pid
        os.kill(target_pid, signal.SIGKILL)
    return {
        "action": "SIGKILL_SENT",
        "killed_vm_id": vm_id,
        "killed_pid": target_pid,
        "message": "Reconciler will detect crash and self-heal within 2 seconds.",
    }
