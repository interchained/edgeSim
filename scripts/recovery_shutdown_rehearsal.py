"""Stop a launcher while its interrupted-store recovery is halfway through deletion."""
import argparse
import json
import os
from pathlib import Path
import signal
import subprocess
import sys
from tempfile import TemporaryDirectory
import time
from urllib.request import urlopen

import psutil
from playwright.sync_api import sync_playwright

from demo.fresh_store import INTENT, arm_reset
from demo.localdb import available_port, local_database, pg_command
from demo.reset import reset_demo
from demo.store import Store


def rehearse(directory, page, keyboard):
    root = directory / ".edgesim"
    journal = root / "journal"
    with local_database(root, temporary_port=True) as dsn:
        store = Store(dsn)
        store.init_schema()
        reset_demo(store, journal).close()
        arm_reset(root, journal, dsn, "interrupted-rehearsal")
    # Filesystem load only: these entries are never presented as journal operations.
    groups = [f"group-{i:03d}" for i in range(128)]
    for name in groups:
        group = journal / name
        group.mkdir()
        for i in range(128):
            (group / str(i)).touch()
    intent = json.loads((root / INTENT).read_text())
    parked = root / f".edgesim-reset-{intent['id']}-journal"
    port = available_port()
    url = f"http://127.0.0.1:{port}"
    env = dict(os.environ, EDGESIM_PG_PORT=str(available_port()))
    for key in ("EDGESIM_JOURNAL", "DEMO_DATABASE_URL", "DATABASE_URL"):
        env.pop(key, None)
    project = str(Path(__file__).resolve().parents[1])
    env["PYTHONPATH"] = os.pathsep.join((project, env.get("PYTHONPATH", "")))
    def launch(log):
        return subprocess.Popen([sys.executable, "-m", "demo", "--port", str(port)],
                                cwd=directory, env=env, stdout=log, stderr=log,
                                **({"creationflags": subprocess.CREATE_NEW_PROCESS_GROUP} if os.name == "nt" else {}))
    with (directory / "launcher.log").open("w+") as log:
        launcher = launch(log)
        frozen = None
        try:
            deadline = time.monotonic() + 90
            while time.monotonic() < deadline and launcher.poll() is None:
                if parked.exists() and any(not (parked / name / "0").exists() for name in groups):
                    # A Windows venv can launch Python through a redirector process.
                    children = psutil.Process(launcher.pid).children(recursive=True)
                    for child in reversed(children):
                        try:
                            if "spawn_main" in " ".join(child.cmdline()):
                                child.suspend()
                                frozen = child
                                break
                        except psutil.NoSuchProcess:
                            continue
                    if frozen is not None:
                        break
                time.sleep(.003)
            if frozen is None:
                raise RuntimeError("Cleanup never reached deletion")
            assert any((parked / name / "0").exists() for name in groups), "Fixture was already removed"
            page.goto(url)
            page.locator("body.fresh-busy").wait_for(state="attached")
            page.locator("#fresh-steps").get_by_text("Clear the NEDB journal directory", exact=True).wait_for()
            start = time.monotonic()
            if keyboard:
                launcher.send_signal(signal.CTRL_BREAK_EVENT if os.name == "nt" else signal.SIGINT)
            else:
                page.locator("#stop-main").click()
            page.get_by_text("SYSTEM SHUTDOWN", exact=True).wait_for()
            assert not page.locator("#open-incident").is_visible()
            assert not page.locator("#open-review").is_visible()
            assert launcher.wait(timeout=8) == 0
            elapsed = time.monotonic() - start
            assert elapsed < 8 and (root / INTENT).exists()
            print(f"Stopped with cleanup suspended in {elapsed:.2f} s. Confirmed reset intent retained.", flush=True)
            frozen = None
            launcher = launch(log)
            deadline = time.monotonic() + 120
            while time.monotonic() < deadline and launcher.poll() is None:
                try:
                    with urlopen(url + "/api/fresh-stores", timeout=2) as response:
                        job = json.load(response)
                except OSError:
                    time.sleep(.1)
                    continue
                if job["state"] == "failed":
                    raise RuntimeError(job["error"])
                if job["state"] == "complete":
                    break
                time.sleep(.1)
            else:
                raise RuntimeError("Interrupted replacement did not resume")
            assert not (root / INTENT).exists() and not parked.exists()
            with urlopen(url + "/api/state") as response:
                state = json.load(response)
            assert state["running"] and len(state["fleet"]) == 24 and state["head"] >= 24
            page.goto(url)
            page.locator(".fv-device").first.wait_for()
            page.locator("#stop-main").click()
            assert launcher.wait(timeout=20) == 0
            print("PASS: resumed partial deletion and restarted a fresh, running 24-device fleet.")
        finally:
            if frozen is not None and frozen.is_running():
                try:
                    frozen.resume()
                except psutil.NoSuchProcess:
                    pass
            if launcher.poll() is None:
                launcher.kill()
                launcher.wait()
            if sys.exc_info()[0]:
                cluster = root / "postgres"
                if cluster.exists() and pg_command("pg_ctl", "-D", cluster, "status", capture_output=True).returncode == 0:
                    pg_command("pg_ctl", "-D", cluster, "-m", "fast", "-w", "stop")
                log.seek(0)
                print(log.read()[-4000:], file=sys.stderr)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--keyboard", action="store_true", help="Send an OS interrupt instead of clicking Stop")
    args = parser.parse_args()
    with TemporaryDirectory() as tmp, sync_playwright() as driver:
        browser = driver.chromium.launch(executable_path=os.getenv("CHROMIUM_PATH"))
        rehearse(Path(tmp), browser.new_page(), args.keyboard)
