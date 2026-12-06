# Self-Healing Firecracker Cluster

A Kubernetes-style control plane written in Python (`FastAPI` + `asyncio` + `httpx`) that maintains a desired number of live **AWS Firecracker microVMs** on `/dev/kvm`. A background reconciliation loop continuously monitors process and control-socket health, cleans up crashed instances, and boots fresh replacement microVMs automatically in under a second.

## Architecture & Reliability Controls

* **Desired-State Reconciliation Loop:** Every `2.0` seconds, the supervisor compares `desired_replicas` (default `3`, scalable `0–6`) against active microVMs and scales up or down to match.
* **Dual Health Probing:** Each microVM is verified via both OS process liveness (`poll()`) and a live HTTP heartbeat (`GET /` over its Unix domain socket verifying `state == "Running"`).
* **Copy-on-Write Root Disks:** Uses `cp --reflink=auto` to give every microVM its own isolated writable disk clone without duplicating base image storage on Btrfs, preventing concurrent ext4 corruption.
* **Crash-Loop Circuit Breaker:** Stops spawning if `5` consecutive microVM boots fail, preventing runaway CPU/disk exhaustion during host misconfigurations.
* **Automatic Cleanup:** Dead Unix sockets, logs, and temporary rootfs clones are unlinked immediately on crash detection, scale-down, or server shutdown.

## Control-Plane API

* `GET /cluster` — Returns `desired_replicas`, `healthy_replicas`, active microVM nodes (`vm_id`, `pid`, `uptime_sec`, `socket`), and recent `SELF_HEALED` events
* `PUT /cluster/scale` — Dynamically scales the cluster (`{"replicas": 0..6}`) and resets any tripped circuit breaker
* `POST /cluster/chaos/{vm_id}` — Chaos testing endpoint that sends `SIGKILL` to a chosen microVM to trigger immediate detection and replacement

## Project Files

* `main.py` — FastAPI server, `ClusterSupervisor` reconciler loop, Firecracker Unix-socket launcher, and health prober
* `test_self_healing.py` — Live end-to-end verification script using real `OS SIGKILL` crash injection and dynamic scaling checks
* `Dockerfile` — Container packaging (`python:3.12-slim`) configurable via `FIRECRACKER_BIN`, `KERNEL_PATH`, and `ROOTFS_PATH`
* `requirements.txt` — Pinned Python dependencies

## Local Verification (`/dev/kvm` on Linux)

1. Start the cluster supervisor (Tab 1):

    python3 -m venv .venv
    source .venv/bin/activate
    pip install -r requirements.txt
    python -m uvicorn main:app --host 127.0.0.1 --port 8000

2. Run the live chaos & self-healing suite (Tab 2):

    source .venv/bin/activate
    python test_self_healing.py

Verified output on Fedora Workstation 45 (`/dev/kvm`, Firecracker `v1.10.1`):

    [TEST 1] Cluster booted 3/3 microVMs -> ['node-3de26b', 'node-522603', 'node-a6846b']
    [TEST 2] Sending SIGKILL to node-3de26b (PID 35367)...
    [TEST 2] Self-healed! node-3de26b -> node-0463f9 in 748.9 ms
    [TEST 3] Scaled down to 1/1 -> ['node-522603']
    [TEST 4] Scaled back up to 3/3 -> ['node-522603', 'node-bbc614', 'node-0ae88f']

    [PASS] All self-healing Firecracker cluster checks passed!
