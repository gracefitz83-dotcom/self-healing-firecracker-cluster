import os
import signal
import sys
import time

import httpx

BASE_URL = "http://127.0.0.1:8000"


def wait_for_healthy(client: httpx.Client, target: int, timeout: float = 15.0) -> dict:
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        resp = client.get(f"{BASE_URL}/cluster")
        resp.raise_for_status()
        data = resp.json()
        if data["healthy_replicas"] == target:
            return data
        time.sleep(0.5)
    raise RuntimeError(f"Timed out waiting for {target} healthy microVMs: {data}")


def main() -> None:
    with httpx.Client(timeout=10.0) as client:
        # 1. Verify initial 3/3 desired state
        status = wait_for_healthy(client, target=3)
        initial_ids = [n["vm_id"] for n in status["nodes"]]
        print(f"[TEST 1] Cluster booted 3/3 microVMs -> {initial_ids}")

        # 2. Simulate sudden crash by killing microVM #1 directly via OS SIGKILL
        victim = status["nodes"][0]
        victim_id = victim["vm_id"]
        victim_pid = victim["pid"]
        print(f"[TEST 2] Sending SIGKILL to {victim_id} (PID {victim_pid})...")
        os.kill(victim_pid, signal.SIGKILL)

        # Wait until victim is gone, 3/3 are healthy again, and recovery event is logged
        deadline = time.monotonic() + 12.0
        healed_status = None
        while time.monotonic() < deadline:
            data = client.get(f"{BASE_URL}/cluster").json()
            current_ids = [n["vm_id"] for n in data["nodes"]]
            if (
                data["healthy_replicas"] == 3
                and victim_id not in current_ids
                and data["healing_events_total"] >= 1
            ):
                healed_status = data
                break
            time.sleep(0.5)

        if healed_status is None:
            print("[FAIL] Cluster did not self-heal in time!")
            sys.exit(1)

        last_event = healed_status["recent_events"][-1]
        print(
            f"[TEST 2] Self-healed! {last_event['dead_vm_id']} -> "
            f"{last_event['replacement_vm_id']} in {last_event['recovery_ms']} ms"
        )

        # 3. Scale down to 1 replica
        r = client.put(f"{BASE_URL}/cluster/scale", json={"replicas": 1})
        r.raise_for_status()
        scaled_down = r.json()
        assert scaled_down["healthy_replicas"] == 1, scaled_down
        print(
            f"[TEST 3] Scaled down to 1/1 -> "
            f"{[n['vm_id'] for n in scaled_down['nodes']]}"
        )

        # 4. Scale back up to 3 replicas
        r = client.put(f"{BASE_URL}/cluster/scale", json={"replicas": 3})
        r.raise_for_status()
        scaled_up = wait_for_healthy(client, target=3)
        print(
            f"[TEST 4] Scaled back up to 3/3 -> "
            f"{[n['vm_id'] for n in scaled_up['nodes']]}"
        )

        print("\n[PASS] All self-healing Firecracker cluster checks passed!")


if __name__ == "__main__":
    main()
