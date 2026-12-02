"""Run python -m demo.server to serve a local EdgeSim instance."""
import argparse
from contextlib import ExitStack
import json
import mimetypes
import os
import sys
import threading
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from urllib.parse import urlsplit
from uuid import uuid4

from . import console, temporal, readings
from .journal import Journal
from .fresh_run import FreshRun
from .incident import Incident
from .reset import prepare_directory, reset_demo, RESET_MARKER
from .runtime_worker import Worker
from .review import Review
from .simulation import Simulation
from .store import Store
from .terminal import StopRequest, stop_keys
from .verify import tamper, verify

STATIC = Path(__file__).with_name("static")


class Runtime:
    def __init__(self, path, tick, report, stop, store, fresh=False):
        self.path = Path(path).resolve()
        self.tick = tick
        self.store = store
        self.report = report
        self.lock = threading.RLock()
        report("Opening PostgreSQL and preparing indexes")
        self.store.init_schema()
        self.store.seed()
        prepare_directory(self.path)
        if (self.path / RESET_MARKER).exists():
            report("Resuming the interrupted demo reset")
            self.journal = reset_demo(self.store, self.path)
        else:
            self.journal = Journal(self.path, self.store, report, stop)
        if fresh:
            report("Sealing device registrations in the new journal")
            while not stop.is_set() and self.journal.drain(self.store):
                pass
            if not stop.is_set() and (self.journal.head != 24 or self.store.backlog()):
                raise RuntimeError("Fresh-store seed did not seal exactly 24 device registrations")
        if stop.is_set():
            self.journal.close()
            raise InterruptedError("Stopped before starting fleet")
        report("Starting fleet and shadow writer")
        self.start()

    def start(self):
        self.comparison = temporal.LiveComparison(self.journal, self.store.stop, self.store)
        self.run_id = uuid4().hex
        self.last_verify = None
        self.writer_error = None
        self.sim = Simulation(self.store, tick_seconds=self.tick, sealed_through=self.journal.sealed_outbox_id)
        self.shutdown = threading.Event()
        self.writer = threading.Thread(target=self.drain, name="shadow-writer", daemon=True)
        self.sim.start()
        self.writer.start()

    def drain(self):
        while not self.shutdown.is_set():
            try:
                count = self.journal.drain(self.store)
                self.writer_error = None
            except Exception as exc:
                if self.store.stop.is_set():
                    return
                self.writer_error = str(exc)
                if (self.path / ".edgesim-appending").exists():
                    self.sim.stop()
                    print(f"EdgeSim shadow writer paused: {exc}", file=sys.stderr, flush=True)
                    return
                self.shutdown.wait(1)
                continue
            if not count:
                self.shutdown.wait(.2)

    def stop(self):
        self.shutdown.set()
        self.comparison.close()
        self.sim.stop()
        self.writer.join()
        self.journal.close()

    def identity(self):
        return self.run_id

    def progress(self):
        return {**self.comparison.progress, "cached_through":len(self.comparison.rows)}

    def finish(self):
        self.shutdown.set()
        self.sim.stopping.set()
        self.store.cancel_waits()
        with self.lock:
            self.comparison.close()
            self.sim.stop()
            self.writer.join()
            self.journal.checkpoint_for_shutdown(self.report)
            self.journal.close()

    def status(self):
        with self.lock:
            return {"run_id": self.run_id, **console.live(self.store), **self.sim.status(), "head": self.journal.head,
                    "tail": self.journal.tail(16), "backlog": self.store.backlog(),
                    "history_cached":len(self.comparison.rows), "history_prepare_error":self.comparison.prepare_error,
                    "verification": self.last_verify, "writer_error": self.writer_error}

    def action(self, op, body):
        if op == "prepare-history":
            self.comparison.prepare()
            return {"preparing": True}
        if op == "history":
            seq = body["seq"]
            snapshot, stamp = self.comparison.rewind(seq)
            return {**console.historical(snapshot), "seq":seq, "transaction_time":stamp}
        if op == "temporal":
            result = self.comparison.compare(body["at"])
            return {**result, "believed": console.historical(result["believed"]),
                    "true": console.historical(result["true"])}
        with self.lock:
            if self.store.stop.is_set():
                raise RuntimeError("EdgeSim is stopping")
            if op == "pause":
                self.sim.stop()
                return self.sim.status()
            if op in {"control", "resume", "tamper"} and self.writer_error:
                raise RuntimeError(self.writer_error)
            if op == "resume":
                self.sim.start()
                return self.sim.status()
            if op == "readings":
                return readings.recent(self.store, body["device_id"])
            if op == "control":
                return self.sim.control(**body)
            if op == "tamper":
                applied = tamper(self.store, body["kind"])
                self.last_verify = {**(self.last_verify or {}), "stale":True}
                return applied
            if op == "verify":
                result = verify(self.store, self.journal)
                self.last_verify = {k: result.get(k) for k in ("verdict","chain_ok","head")}
                diffs = result["divergences"]
                self.last_verify["count"] = None if diffs is None else len(diffs)
                return result
            if op == "trace":
                return temporal.trace(self.journal, body["record_id"], body.get("table"))
            if op == "reset" and body.get("confirm") == "RESET":
                self.stop()
                self.journal = reset_demo(self.store, self.path)
                self.start()
                return {"reset": True}
            raise ValueError("Unknown request")


class Handler(BaseHTTPRequestHandler):
    def log_request(self, code="-", size="-"):
        if self.command == "GET" and self.path in ("/api/state", "/api/fresh-stores", "/api/startup") and code == 200:
            return
        super().log_request(code, size)

    def send_data(self, status, data, mime):
        self.send_response(status)
        self.send_header("Content-Type", mime)
        self.send_header("Content-Length", str(len(data)))
        self.send_header("Cache-Control", "no-store")
        self.send_header("X-Content-Type-Options", "nosniff")
        self.end_headers()
        self.wfile.write(data)

    def json(self, status, obj):
        self.send_data(status, json.dumps(obj, allow_nan=False).encode(), "application/json")

    def do_GET(self):
        path = urlsplit(self.path).path
        if path == "/api/fresh-stores":
            self.json(200, {**self.server.fresh.status(), "stopping": self.server.stop_requested.is_set()})
            return
        if self.server.stop_requested.is_set() and path.startswith("/api/") and path != "/api/startup":
            self.json(503, {"error": self.server.stage})
            return
        if path == "/api/temporal/progress" and self.server.runtime is not None:
            self.json(200, self.server.runtime.progress())
            return
        if path == "/api/incident":
            self.json(200, self.server.incident.status())
            return
        if path == "/api/review":
            self.json(200, self.server.review.status())
            return
        if path == "/api/startup":
            self.json(200, {"stage": self.server.stage, "error": self.server.startup_error,
                            "ready": self.server.runtime is not None, "stopping":self.server.stop_requested.is_set(),
                            "checkpoint":self.server.checkpoint_status, "note":self.server.shutdown_note,
                            "elapsed": round(time.monotonic() - self.server.started)})
            return
        if path == "/api/state":
            try:
                runtime = self.server.runtime
                if runtime is None:
                    self.json(503, {"error":self.server.startup_error or self.server.stage})
                else:
                    self.json(200, runtime.status())
            except Exception as exc:
                self.json(503, {"error": str(exc)})
            return
        assets = {"/": "index.html", **{"/" + f.name: f.name for f in STATIC.iterdir() if f.suffix in {".js", ".css"}}}
        if path not in assets:
            self.send_error(404)
            return
        file = STATIC / assets[path]
        self.send_data(200, file.read_bytes(), mimetypes.guess_type(file.name)[0]+"; charset=utf-8")

    def do_POST(self):
        # Local-only, same-origin JSON controls (including the fixed demo tamper actions).
        host = self.headers.get("Host")
        if host not in self.server.allowed_hosts or self.headers.get("Origin") not in (None, f"http://{host}"):
            self.send_error(403)
            return
        if not self.path.startswith("/api/") or self.headers.get_content_type() != "application/json":
            self.send_error(415)
            return
        try:
            size = int(self.headers.get("Content-Length", "0"))
            if not 0 < size <= 8192:
                raise ValueError("Expected a small JSON request")
            body = json.loads(self.rfile.read(size))
            if not isinstance(body, dict):
                raise ValueError("Expected a JSON object")
            if self.path == "/api/shutdown":
                self.server.stop_requested.request("HTTP POST /api/shutdown")
                self.json(202, {"stopping": True})
            elif self.server.stop_requested.is_set():
                self.json(503, {"error":self.server.stage})
            elif self.path == "/api/fresh-stores":
                with self.server.reset_lock:
                    runtime = self.server.runtime
                    job = self.server.fresh.status()
                    duplicate = job["run_id"] == body.get("run_id") and job["state"] in ("running", "complete")
                    live_id = runtime.identity() if runtime is not None and not duplicate else None
                    receipt = self.server.fresh.start(body, live_id)
                self.json(202, receipt)
            elif self.server.fresh.status()["state"] == "running" and not self.path.startswith("/api/review"):
                self.json(503, {"error": "Replacing live demo stores"})
            elif self.path.startswith("/api/incident/"):
                self.json(200, self.server.incident.action(self.path[14:], body.get("case_id")))
            elif self.path == "/api/review":
                self.json(202, self.server.review.start())
            elif self.path == "/api/review/cancel":
                self.json(200, self.server.review.cancel(body.get("run_id")))
            elif self.path == "/api/reset":
                with self.server.reset_lock:
                    runtime = self.server.runtime
                    if runtime is None or self.server.fresh.state == "running":
                        raise ValueError("Live stores are unavailable during replacement")
                    result = runtime.action("reset", body)
                self.json(200, result)
            elif self.server.runtime is None:
                self.json(503, {"error": self.server.startup_error or self.server.stage})
            else:
                self.json(200, self.server.runtime.action(self.path[5:], body))
        except (TypeError, ValueError, KeyError, RuntimeError) as exc:
            self.json(400, {"error": str(exc)})
        except Exception as exc:
            self.log_error("%s", exc)
            self.json(500, {"error": str(exc)})


def main(managed_database=False):
    parser = argparse.ArgumentParser()
    parser.add_argument("--port", type=int, default=8787)
    parser.add_argument("--tick", type=float, default=2)
    parser.add_argument("--journal", default=os.getenv("EDGESIM_JOURNAL", ".edgesim/journal"))
    parser.add_argument("--no-terminal-keys", action="store_true",
                        help="Disable Windows terminal key reading; OS interrupts and UI Stop remain available")
    args = parser.parse_args()
    stop = StopRequest()
    with stop_keys(stop, terminal_keys=not args.no_terminal_keys), ExitStack() as resources, ThreadingHTTPServer(("127.0.0.1", args.port), Handler) as server:
        server.allowed_hosts = {f"{h}:{server.server_port}" for h in ("localhost", "127.0.0.1")}
        server.stop_requested = stop
        server.started = time.monotonic()
        server.checkpoint_status = ""
        server.shutdown_note = ""
        server.stage = "Starting EdgeSim"
        server.startup_error = None
        server.runtime = None
        server.reset_lock = threading.Lock()
        owns_pg = managed_database and not (os.getenv("DEMO_DATABASE_URL") or os.getenv("DATABASE_URL"))
        root = Path(".edgesim").absolute()
        journal_path = Path(args.journal).absolute()
        standard_paths = journal_path == root / "journal"
        pg_services = ExitStack()
        dsn = Store().dsn
        worker_lock = threading.Lock()
        worker = None
        server.review = Review()
        resources.callback(server.review.close)
        server.incident = Incident(stop)
        resources.callback(server.incident.close)

        def report(message):
            server.stage = message
            if stop.is_set() and ("checkpoint" in message.lower() or "restart recovery" in message):
                server.checkpoint_status = message
            phase = "shutdown" if stop.is_set() else "startup"
            print(f"[{phase} +{time.monotonic()-server.started:.1f}s] {message}", file=sys.stderr, flush=True)

        def check_stop():
            if stop.is_set():
                raise InterruptedError("Launcher is stopping")

        def start_pg():
            nonlocal dsn
            from .localdb import local_database
            check_stop()
            dsn = pg_services.enter_context(local_database(root, launcher=True))

        def open_fleet(fresh=False):
            nonlocal worker
            with worker_lock:
                check_stop()
                worker = current = Worker()
            runtime = current.manager.open_runtime(args.journal, args.tick, dsn, fresh)
            with worker_lock:
                check_stop()
                server.runtime = runtime
            return runtime

        def close_fleet(event):
            nonlocal worker
            with worker_lock:
                current, runtime = worker, server.runtime
                worker = server.runtime = None
            if current is not None:
                current.close(runtime, args.journal, event)

        def cluster_id():
            with Store(dsn).connect() as conn:
                return conn.execute("SELECT system_identifier FROM pg_control_system()").fetchone()["system_identifier"]

        def replace(step, detail):
            from .fresh_store import arm_reset, validate_reset
            step("Check ownership of the live demo stores")
            validate_reset(root, journal_path, dsn)
            old_cluster = cluster_id()
            detail(f"Original PostgreSQL cluster {old_cluster}")
            check_stop()
            step("Stop the fleet and close NEDB")
            close_fleet(detail)
            try:
                check_stop()
                arm_reset(root, journal_path, dsn, server.fresh.run_id)
            except Exception:
                # Validation can change while the worker is stopping.
                if not stop.is_set():
                    open_fleet()
                raise
            step("Stop the local PostgreSQL server")
            from .localdb import stop_for_replacement
            stop_for_replacement(root / "postgres", dsn, detail, stop)
            pg_services.close()
            rebuild(step, detail, old_cluster)

        def rebuild(step, detail, old_cluster=None):
            from .reset_worker import clear_stores
            if not clear_stores(root, journal_path, step, detail, stop):
                raise RuntimeError("Confirmed replacement receipt is missing")
            check_stop()
            step("Initialize and start a new PostgreSQL cluster")
            start_pg()
            new_cluster = cluster_id()
            if new_cluster == old_cluster:
                raise RuntimeError("PostgreSQL returned the original cluster identifier after replacement")
            detail(f"New PostgreSQL cluster {new_cluster}")
            step("Open the new NEDB journal and seal 24 device registrations")
            runtime = open_fleet(fresh=True)
            step("Check the restarted fleet")
            status = runtime.status()
            if not status["running"] or len(status["fleet"]) != 24 or status["head"] < 24:
                raise RuntimeError("The new fleet failed its startup check")
            detail(f"24 devices running · journal at #{status['head']} · run {status['run_id'][:8]}")

        server.fresh = FreshRun(owns_pg and standard_paths,
                                "" if owns_pg and standard_paths else
                                "Physical replacement requires the launcher's local PostgreSQL and default demo journal.",
                                replace)

        def boot():
            try:
                if owns_pg:
                    from .localdb import launcher_lease
                    resources.enter_context(launcher_lease(root))
                    resources.callback(pg_services.close)
                    if standard_paths:
                        from .fresh_store import INTENT, checked_path
                        marker = checked_path(root / INTENT)
                        if marker.is_file():
                            plan = json.loads(marker.read_text())
                            report("Resuming the confirmed store replacement")
                            server.fresh.resume(plan.get("run_id") or plan["id"], rebuild)
                            report("Console ready")
                            return
                    report("Starting local PostgreSQL")
                    start_pg()
                open_fleet()
                report("Console ready")
            except (Exception, SystemExit) as exc:
                if stop.is_set():
                    return
                server.startup_error = f"{type(exc).__name__}: {exc}"
                report("Startup stopped: " + server.startup_error)

        bootstrap = threading.Thread(target=boot, name="store-startup")
        bootstrap.start()
        print(f"EdgeSim http://127.0.0.1:{server.server_port}", file=sys.stderr, flush=True)
        try:
            server.timeout = .2
            next_update = time.monotonic() + 5
            while not server.stop_requested.is_set():
                server.handle_request()
                with worker_lock:
                    if worker is not None:
                        worker.report_stages(server.fresh.detail if server.fresh.state == "running" else report)
                if server.runtime is not None:
                    server.stage = "Console ready"
                if (bootstrap.is_alive() or server.fresh.state == "running") and time.monotonic() >= next_update:
                    job = server.fresh.status()
                    if job["state"] == "running" and job["steps"]:
                        receipt = job["steps"][-1]
                        message = " · ".join(filter(None, (receipt["label"], receipt["detail"])))
                        report(message)
                    elif not server.startup_error:
                        report(server.stage)
                    next_update = time.monotonic() + 5
        except KeyboardInterrupt:
            stop.request("keyboard interrupt")
        finally:
            stop.set()
            server.review.request_close()
            reason = stop.source or "launcher cleanup"
            print(f"EdgeSim is stopping. Source: {reason}.", file=sys.stderr, flush=True)
            def close_stores():
                try:
                    try:
                        close_fleet(report)
                    finally:
                        bootstrap.join()
                        server.fresh.join()
                        report("Closing local database services")
                        resources.close()
                finally:
                    finished.set()

            finished = threading.Event()
            job = server.fresh.status()
            from .fresh_store import INTENT
            if owns_pg and standard_paths and (root / INTENT).is_file():
                server.shutdown_note = "The next launch will resume the confirmed store replacement."
            if job["steps"] and (job["state"] == "running" or server.shutdown_note):
                server.stage = "Pausing store replacement · " + job["steps"][-1]["label"]
            elif server.runtime is None:
                server.stage = "Closing the launcher during startup"
            else:
                server.stage = "Stopping fleet writes and closing NEDB"
            closer = threading.Thread(target=close_stores, name="shutdown-coordinator")
            closer.start()
            while not finished.is_set():
                server.handle_request()
            closer.join()
            # Serve the final receipt long enough for the shutdown screen to read it.
            server.stage = "Local services closed"
            until = time.monotonic() + .65
            while time.monotonic() < until:
                server.handle_request()
    print("EdgeSim stopped.", file=sys.stderr, flush=True)


if __name__ == "__main__":
    main()
