"""Run the resumable part of a confirmed reset outside the HTTP launcher."""
from multiprocessing import get_context, parent_process
from multiprocessing.connection import wait
import os
import signal
from threading import Thread

from .fresh_store import finish_reset


def _cleanup(root, journal, send):
    # If the launcher disappears, the old worker must never race a new launcher.
    parent = parent_process()
    def watch_parent():
        wait([parent.sentinel])
        os._exit(1)
    Thread(target=watch_parent, daemon=True).start()
    for name in ("SIGINT", "SIGBREAK", "SIGTSTP"):
        if hasattr(signal, name):
            signal.signal(getattr(signal, name), signal.SIG_IGN)
    try:
        done = finish_reset(root, journal, lambda msg: send.send(("step", msg)),
                            lambda msg: send.send(("detail", msg)))
        send.send(("done", done))
    except (Exception, SystemExit) as exc:
        send.send(("error", str(exc) or type(exc).__name__))
    finally:
        send.close()


def clear_stores(root, journal, step, detail, stop):
    ctx = get_context("spawn")
    recv, send = ctx.Pipe(duplex=False)
    process = ctx.Process(target=_cleanup, args=(root, journal, send), name="clear-demo-stores", daemon=True)
    try:
        process.start()
        send.close()
        while not stop.is_set():
            if not recv.poll(.1):
                if process.is_alive():
                    continue
                raise RuntimeError("Cleanup worker exited before reporting completion")
            kind, value = recv.recv()
            if kind == "done":
                return value
            if kind == "error":
                raise RuntimeError(value)
            (step if kind == "step" else detail)(value)
        raise InterruptedError("Store replacement paused at shutdown. The next launch resumes setup.")
    finally:
        recv.close()
        send.close()
        if process.pid is not None:
            if process.is_alive():
                process.terminate()
            process.join(1)
            if process.is_alive():
                process.kill()
                process.join()
            process.close()
