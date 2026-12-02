"""Authorize and resume physical replacement of an owned local store pair."""
import json
import os
from pathlib import Path
import stat
import tempfile
import time
from uuid import UUID, uuid4

import psycopg
from psycopg.conninfo import make_conninfo

from .localdb import managed_instance, pg_command, stop_postmaster
from .reset import MARKER, SIGNATURE

INTENT = ".edgesim-physical-reset.json"
LABELS = {"journal": "Clear the NEDB journal directory", "postgres": "Clear the PostgreSQL data directory"}
TABLES = {"devices", "readings", "alerts", "operator_actions", "shadow_outbox"}
DATABASES = {"postgres", "template0", "template1", "edgesim"}


def checked_path(value):
    """Check the lexical path before following any directory links or junctions."""
    path = Path(value)
    if ".." in path.parts:
        raise ValueError("Use a direct path for the managed stores")
    path = path.absolute()
    for item in (*reversed(path.parents), path):
        try:
            info = item.lstat()
        except FileNotFoundError:
            continue
        if stat.S_ISLNK(info.st_mode) or getattr(info, "st_file_attributes", 0) & stat.FILE_ATTRIBUTE_REPARSE_POINT:
            raise ValueError(f"Store path contains a link or junction: {item}")
    return path


def _paths(root, journal):
    root = checked_path(root)
    journal = checked_path(journal)
    if root in {Path(root.anchor), Path.home()} or journal != root / "journal":
        raise ValueError("Physical reset requires the launcher's managed postgres and journal directories")
    checked_path(root / INTENT)
    return root, journal, checked_path(root / "postgres")


def _identity(path):
    info = path.stat()
    if not stat.S_ISDIR(info.st_mode) or not info.st_ino:
        raise ValueError(f"Cannot identify store directory: {path}")
    return [info.st_dev, info.st_ino]


def _check_catalog(owned, cluster):
    with psycopg.connect(owned) as conn:
        database, user, data_dir = conn.execute(
            "SELECT current_database(), current_user, current_setting('data_directory')"
        ).fetchone()
        if database != "edgesim" or user != "edgesim" or not os.path.samefile(data_dir, cluster):
            raise ValueError("The PostgreSQL connection does not identify the managed EdgeSim cluster")
        databases = {r[0] for r in conn.execute("SELECT datname FROM pg_database")}
        if databases != DATABASES:
            raise ValueError("Cluster database inventory differs from a dedicated EdgeSim installation")
        if conn.execute("SELECT 1 FROM pg_roles WHERE rolname <> 'edgesim' AND rolname !~ '^pg_' LIMIT 1").fetchone():
            raise ValueError("Cluster contains additional PostgreSQL roles")
        if conn.execute("SELECT 1 FROM pg_tablespace WHERE spcname NOT IN ('pg_default', 'pg_global')").fetchone():
            raise ValueError("Cluster contains additional PostgreSQL tablespaces")
    for db in ("edgesim", "postgres", "template1"):
        with psycopg.connect(make_conninfo(owned, dbname=db)) as conn:
            if conn.execute("""SELECT 1 FROM pg_namespace WHERE nspname NOT IN
                               ('public','pg_catalog','information_schema','pg_toast')
                               AND nspname !~ '^pg_(toast_)?temp_[0-9]+$' LIMIT 1""").fetchone():
                raise ValueError(f"{db} contains additional PostgreSQL schemas")
            relations = {r[0] for r in conn.execute("""SELECT relname FROM pg_class
                         WHERE relnamespace = 'public'::regnamespace AND relkind IN ('r','p','v','m','f')""")}
            if relations != (TABLES if db == "edgesim" else set()):
                raise ValueError(f"{db} relation inventory differs from the dedicated demo")
            if conn.execute("SELECT 1 FROM pg_extension WHERE extname <> 'plpgsql' LIMIT 1").fetchone():
                raise ValueError(f"{db} contains additional PostgreSQL extensions")
            if conn.execute("SELECT 1 FROM pg_largeobject_metadata LIMIT 1").fetchone():
                raise ValueError(f"{db} contains PostgreSQL large objects")
            if conn.execute("SELECT 1 FROM pg_proc WHERE pronamespace='public'::regnamespace LIMIT 1").fetchone():
                raise ValueError(f"{db} contains PostgreSQL user-defined functions")


def validate_reset(root, journal, dsn):
    """Read-only preflight for the presenter's reset control."""
    root, journal, cluster = _paths(root, journal)
    if (root / INTENT).exists():
        raise ValueError("An existing physical reset must finish before starting another")
    marker = checked_path(journal / MARKER)
    if not marker.is_file() or marker.read_text() != SIGNATURE:
        raise ValueError("The journal lacks the EdgeSim ownership marker")
    if not checked_path(root / "postgres.password").is_file():
        raise ValueError("Managed PostgreSQL credential file is missing")
    managed_instance(cluster, dsn)
    _check_catalog(dsn, cluster)
    return {"journal": _identity(journal), "postgres": _identity(cluster)}


def _sync_dir(path):
    if os.name != "nt":
        fd = os.open(path, os.O_RDONLY | os.O_DIRECTORY)
        try:
            os.fsync(fd)
        finally:
            os.close(fd)


def arm_reset(root, journal, dsn, run_id=None):
    """Repeat preflight after the worker has stopped; persist the authorized identities."""
    identities = validate_reset(root, journal, dsn)
    root = checked_path(root)
    import psutil
    owner = psutil.Process()
    instance = managed_instance(root / "postgres", dsn)
    intent = {"version": 1, "id": str(uuid4()), "stores": identities, "run_id": run_id,
              "launcher": [owner.pid, owner.create_time()], "postmaster": instance.postmaster}
    with tempfile.NamedTemporaryFile(mode="w", dir=root, delete=False) as tmp:
        json.dump(intent, tmp)
        tmp.flush()
        os.fsync(tmp.fileno())
    temp = Path(tmp.name)
    try:
        temp.replace(root / INTENT)
        _sync_dir(root)
    finally:
        temp.unlink(missing_ok=True)


def _check_offline(cluster, plan, detail):
    import psutil
    status = pg_command("pg_ctl", "-D", cluster, "status", capture_output=True)
    pid_file = checked_path(cluster / "postmaster.pid")
    if status.returncode == 3 and not pid_file.exists():
        return
    # After a launcher crash, an isolated postgres process can outlive its
    # parent. Stop only the exact instance which the dead launcher authorized.
    pid, created = plan["launcher"]
    try:
        owner_alive = psutil.Process(pid).create_time() == created
    except psutil.NoSuchProcess:
        owner_alive = False
    if not owner_alive and pid_file.exists():
        fields = pid_file.read_text().splitlines()
        postmaster = fields[:4]
        if postmaster == plan["postmaster"] and len(postmaster) == 4:
            if status.returncode == 3:
                # The authorized postmaster also crashed, leaving its PID file.
                return
            if status.returncode == 0:
                if fields[-1].strip() == "stopping":
                    stop_postmaster(cluster, postmaster, detail, already_stopping=True)
                    return
                password = checked_path(cluster.parent / "postgres.password").read_text().strip()
                dsn = make_conninfo(host="127.0.0.1", port=int(postmaster[3]), dbname="edgesim",
                                    user="edgesim", password=password, connect_timeout=4)
                _check_catalog(dsn, cluster)
                stop_postmaster(cluster, postmaster, detail)
                return
    raise ValueError("PostgreSQL must be confirmed stopped before clearing either store")


def _check_tree(root, detail=None):
    """Inspect entries using the metadata returned by Windows directory enumeration."""
    if root.is_mount():
        raise ValueError(f"Refusing to clear a mounted store: {root}")
    pending = [root]
    checked = 0
    started = last = time.monotonic()
    while pending:
        with os.scandir(pending.pop()) as entries:
            for entry in entries:
                info = entry.stat(follow_symlinks=False)
                linked = stat.S_ISLNK(info.st_mode) or getattr(info, "st_file_attributes", 0) & stat.FILE_ATTRIBUTE_REPARSE_POINT
                directory = stat.S_ISDIR(info.st_mode)
                # Windows volume mount points are reparse points.
                if linked or (directory and os.name != "nt" and os.path.ismount(entry.path)):
                    raise ValueError(f"Store contains a link, junction or mount: {entry.path}")
                if directory:
                    pending.append(entry.path)
                checked += 1
                now = time.monotonic()
                if detail and now - last >= .5:
                    detail(f"{checked:,} entries inspected · {checked / (now - started):,.0f} entries/s")
                    last = now
    if detail:
        detail(f"{checked:,} entries inspected in {root.name}")
    return checked


def _clear_tree(root, total, detail):
    """Remove files in bounded directory batches, reporting completed deletions."""
    removed = 0
    started = last = time.monotonic()

    def tick():
        nonlocal removed, last
        removed += 1
        now = time.monotonic()
        if detail and now - last >= .5:
            detail(f"{removed:,} / {total:,} entries removed · {removed / (now - started):,.0f} entries/s")
            last = now

    if os.name == "nt":
        def clear(path):
            with os.scandir(path) as entries:
                for entry in entries:
                    attrs = entry.stat(follow_symlinks=False).st_file_attributes
                    if attrs & stat.FILE_ATTRIBUTE_REPARSE_POINT:
                        raise ValueError(f"Store contains a link or junction: {entry.path}")
                    if entry.is_dir(follow_symlinks=False):
                        clear(entry.path)
                        os.rmdir(entry.path)
                    else:
                        os.unlink(entry.path)
                    tick()
        clear(root)
    else:
        for _, dirs, files, fd in os.fwalk(root, topdown=False, follow_symlinks=False, onerror=_raise_walk_error):
            for name in files:
                os.unlink(name, dir_fd=fd)
                tick()
            for name in dirs:
                os.rmdir(name, dir_fd=fd)
                tick()
    root.rmdir()
    if detail:
        detail(f"{removed:,} entries removed · directory cleared")


def _raise_walk_error(error):
    raise error


def finish_reset(root, journal, report=None, detail=None):
    """Run after the worker and managed PG are closed, also before the next managed startup."""
    root, journal, cluster = _paths(root, journal)
    marker = root / INTENT
    if not marker.exists():
        return False
    plan = json.loads(marker.read_text())
    if plan.get("version") != 1 or set(plan.get("stores", {})) != set(LABELS):
        raise ValueError("Unrecognized physical-reset intent")
    token = str(UUID(plan["id"]))
    if report:
        report("Inspect closed store directories")
    candidates = {}
    for name, active in (("journal", journal), ("postgres", cluster)):
        parked = checked_path(root / f".edgesim-reset-{token}-{name}")
        if active.exists() and parked.exists():
            raise ValueError(f"Refusing reset: {name} has been replaced during recovery")
        current = active if active.exists() else parked
        count = 0
        if current.exists():
            if _identity(current) != plan["stores"][name]:
                raise ValueError(f"Refusing reset: {name} directory identity has changed")
            if name == "postgres" and current == active:
                _check_offline(current, plan, detail or (lambda message: None))
            count = _check_tree(current, detail)
        candidates[name] = (active, parked, count)
    # Rename both directories first. Each rename is atomic; a partial rmtree
    # can only affect quarantined paths whose identities are recorded above.
    for active, parked, _ in candidates.values():
        if active.exists():
            active.rename(parked)
            _sync_dir(root)
    for name, (_, parked, count) in candidates.items():
        if report:
            report(LABELS[name])
        if parked.exists():
            _clear_tree(parked, count, detail)
            _sync_dir(root)
    marker.unlink()
    _sync_dir(root)
    return True
