"""One outbox drainer and one embedded NEDB 30.10.90 writer."""
import json
import os
import time
from collections import deque
from datetime import datetime, timezone
from importlib.machinery import EXTENSION_SUFFIXES
from importlib.metadata import version
from pathlib import Path
from threading import RLock

from nedb import _native

from .journal_recovery import atomic_write, digest, index_path, recover
from .store import canonical, canonical_json, utc_now


def _utc(value):
    if isinstance(value, str):
        value = datetime.fromisoformat(value.replace("Z", "+00:00"))
    if value.tzinfo is None:
        raise ValueError("NEDB valid time requires an offset")
    return canonical(value.astimezone(timezone.utc))


def _operation(node):
    return {**node["entry"], "seq": node["_seq"], "hash": node["_hash"],
            "previous_hash": node["previous_hash"], "transaction_time": node["transaction_time"]}


class Journal:
    def __init__(self, path, store=None, report=None, stop=None):
        if not str(vars(_native).get("__file__", "")).endswith(tuple(EXTENSION_SUFFIXES)):
            raise RuntimeError(f"EdgeSim requires the native wheel for installed nedb-engine {version('nedb-engine')}.")
        self.path = Path(path)
        self._writer = RLock()
        self._resume_store = store
        if (os.getenv("NEDB_DAG_V3", "").strip().lower() in {"1", "true", "yes", "on"}
                or os.getenv("NEDB_SHARED_OPEN", "").strip() == "1" or os.getenv("NEDB_TMK", "").strip()):
            raise RuntimeError("EdgeSim recovery requires an exclusive, unencrypted loose-object journal. "
                               "Unset NEDB_DAG_V3, NEDB_SHARED_OPEN and NEDB_TMK for this demo.")
        recover(self.path, report, stop)
        self.checkpoint = self.path / "checkpoints" / "native-live-v1.bin"
        hydration = os.environ.setdefault("NITRO_NEDB_HYDRATION", "true").strip().lower() == "true"
        if report:
            message = "Opening native NEDB store"
            if hydration:
                message = ("Opening NEDB with its saved hydration checkpoint" if self.checkpoint.is_file()
                           else "Opening NEDB and building its first hydration checkpoint")
            report(message)
        # EdgeSim owns the durability boundary: every batch explicitly flushes
        # before PG acknowledgement. A second ticker can rename MANIFEST while
        # Python is reading it, which Windows file-sharing rules can reject.
        os.environ["NEDB_FLUSH_MS"] = "off"
        if (stop is not None and hydration and not self.checkpoint.is_file()
                and (self.path / "MANIFEST").is_file()):
            from .hydration import first_checkpoint
            first_checkpoint(self.path, stop)
            if not self.checkpoint.is_file():
                raise RuntimeError(f"Native checkpoint was not written to {self.checkpoint}. Check directory access.")
        if stop is not None and stop.is_set():
            raise InterruptedError("Stopped before opening the journal")
        self._core = _native.NedbCore.open(str(self.path))
        self._references = {}
        self._last_hash = None
        self._seq = 0
        self._tail_ids = deque(maxlen=100)
        if store is None:
            for op in self.ops():
                self._remember(op)
        else:
            self._restore_tail(report)
        self._published = (self._seq, tuple(self._tail_ids), self._last_hash)

    def _restore_tail(self, report):
        tip = self._core.tip_collection("journal")
        if not tip:
            if self._core.seq() > 1:
                raise RuntimeError("NEDB journal tip is unavailable. Preserve the store for recovery.")
            self._resume_store = None
            return
        op = _operation(json.loads(tip))
        if op["seq"] + 1 != self._core.seq():
            raise RuntimeError("NEDB journal tip and manifest sequence disagree")
        if report:
            report(f"Loading the latest {min(op['seq'], self._tail_ids.maxlen)} operations at sequence {op['seq']:,}")
        tail = [op]
        while op["previous_hash"] and len(tail) < self._tail_ids.maxlen:
            address = op["previous_hash"]
            if len(address) != 64 or any(c not in "0123456789abcdef" for c in address):
                raise RuntimeError("Invalid previous hash in NEDB journal tail")
            raw = (self.path / "objects" / address[:2] / address[2:]).read_bytes()
            if digest(raw) != address:
                raise RuntimeError("NEDB journal tail failed content verification")
            node = json.loads(raw)
            if node["seq"] != op["seq"] - 1 or node["coll"] != "journal":
                raise RuntimeError("NEDB journal tail sequence mismatch")
            op = _operation({**node["data"], "_seq":node["seq"], "_hash":address})
            tail.append(op)
        for op in reversed(tail):
            self._remember(op)

    def _remember(self, op):
        self._seq = op["seq"]
        self._last_hash = op["hash"]
        self._tail_ids.append(op["id"])
        # Device IDs refer to registration/configuration; heartbeats never
        # replace that causal anchor. Specific readings and runs have unique IDs.
        if op["table_name"] != "devices" or op["event_kind"] in ("device_registered", "config_change"):
            self._references[op["record_id"]] = op["hash"]

    @property
    def head(self):
        return self._published[0]

    def sealed_tip(self):
        seq, _, address = self._published
        return seq, address

    def sealed_outbox_id(self):
        """An ordered receipt for source events. Native puts can precede this boundary."""
        keys = self._published[1]
        return keys[-1] if keys else 0

    def _append(self, raw):
        entry = {k: v for k, v in raw.items() if k != "shadowed_seq"}
        key = str(entry["id"])
        # 30.10.90 accepts idem in the binding but ignores it on the Rust
        # put path. An immutable key and one exclusive writer enforce replay.
        previous = self._core.get("journal", key)
        if previous is not None:
            node = json.loads(previous)
            if node["entry"] != entry:
                raise RuntimeError(f"outbox {key} conflicts with its sealed NEDB entry")
            return node["_seq"]

        refs = [entry["caused_by"]]
        evidence = entry["evidence"]
        if entry["event_kind"] == "pipeline_run":
            refs.extend(evidence if isinstance(evidence, list) else evidence.get("input_ids", []))
        if isinstance(evidence, dict) and evidence.get("reading_id"):
            refs.append(evidence["reading_id"])
        # The raw application reference remains in entry.caused_by, including
        # external roots such as fleet_seed. Native TRACE takes object hashes.
        missing = {r for r in refs if isinstance(r, str) and r not in self._references}
        if self._resume_store and missing:
            for item in self._resume_store.reference_keys(sorted(missing), entry["id"]):
                stored = self._core.get("journal", str(item["id"]))
                if not stored:
                    raise RuntimeError("Outbox references a missing journal operation")
                ancestor = _operation(json.loads(stored))
                if ancestor["id"] != item["id"] or ancestor["record_id"] != item["record_id"]:
                    raise RuntimeError("Journal causal reference does not match its outbox identifier")
                self._references[ancestor["record_id"]] = ancestor["hash"]
        cause_hashes = list(dict.fromkeys(self._references[r] for r in refs
                                           if isinstance(r, str) and r in self._references))
        doc = {"entry": entry, "caused_by": cause_hashes, "previous_hash": self._last_hash,
               "valid_from": _utc(entry["valid_time"]), "transaction_time": canonical(utc_now())}
        node = json.loads(self._core.put("journal", key, canonical_json(doc), idem=key))
        op = _operation(node)
        self._remember(op)
        return op["seq"]

    def drain(self, store, limit=100):
        with self._writer:
            rows = store.pending(limit)
            if not rows:
                return 0
            # A kill inside native put can leave durable object bytes ahead of
            # the buffered ID pointers. Capture the last committed boundary.
            marker = self.path / ".edgesim-appending"
            if marker.exists():
                raise RuntimeError("Unfinished NEDB append. Reopen the journal for recovery.")
            manifest_path = self.path / "MANIFEST"
            manifest = json.loads(manifest_path.read_bytes()) if manifest_path.exists() else {}
            intent = {"next_seq": self._core.seq(), "head": self._core.head(),
                      "tip_hash": manifest.get("tip_hash", ""), "coll_tips": manifest.get("coll_tips", {}),
                      "last_hash": self._last_hash, "ids": [str(row["id"]) for row in rows]}
            atomic_write(marker, canonical_json(intent).encode())
            marks = [(r["id"], self._append(r)) for r in rows]
            self._flush_boundary(manifest_path)
            for outbox_id, _ in marks:
                key = str(outbox_id)
                expected = json.loads(self._core.get("journal", key))["_hash"]
                if index_path(self.path, "journal", key).read_text() != expected:
                    raise RuntimeError(f"NEDB failed to persist index for outbox {key}")
            self._published = (self._seq, tuple(self._tail_ids), self._last_hash)
            marker.unlink()
            store.mark_shadowed_batch(marks)
            return len(marks)

    def _flush_boundary(self, manifest_path):
        # The binding logs flush failures. Only an exact on-disk match allows
        # the caller to acknowledge the batch. Retrying never re-appends it.
        for delay in (0, .05, .15, .4, 1):
            if delay:
                time.sleep(delay)
            self._core.flush()
            try:
                saved = json.loads(manifest_path.read_bytes())
            except (PermissionError, FileNotFoundError):
                continue
            if saved["seq"] == self._core.seq() and saved["head"] == self._core.head():
                return
        raise RuntimeError(f"Journal paused: could not persist the batch in {manifest_path}. "
                           "Pending writes are retained. Stop EdgeSim and check directory access before restarting.")

    def replay_page(self, after, through, store):
        """Read a bounded native changefeed page, including warm-start index gaps."""
        count = through - after
        page = json.loads(self._core.since(after, count))["nodes"]
        if len(page) == count and all(n["_seq"] == after+i for i, n in enumerate(page, 1)):
            return page
        # The pinned engine can have hydrated IDs before its changefeed index
        # covers old sequences. SQL supplies only locators, never replay data.
        head, tail, _ = self._published
        ids = dict(zip(range(head-len(tail)+1, head+1), tail))
        if store is not None:
            ids.update((r["shadowed_seq"], r["id"]) for r in store.replay_ids(after, through))
        result = []
        for seq in range(after+1, through+1):
            key = ids.get(seq)
            raw = self._core.get("journal", str(key)) if key is not None else None
            if raw is None:
                raise RuntimeError(f"Missing native NEDB replay locator at #{seq}")
            node = json.loads(raw)
            if node["_seq"] != seq or node["_id"] != str(key) or node["entry"]["id"] != key:
                raise RuntimeError(f"NEDB replay locator mismatch at #{seq}")
            result.append(node)
        return result

    def ops(self, as_of=None, valid_at=None):
        query = "FROM journal"
        if as_of is not None:
            query += f" AS OF {max(0, int(as_of))}"
        if valid_at is not None:
            query += " VALID AS OF " + json.dumps(_utc(valid_at))
        rows = [_operation(json.loads(s)) for s in self._core.query(query)]
        return sorted(rows, key=lambda row: row["seq"])

    def trace(self, outbox_id, reverse=False):
        query = f'FROM journal WHERE _id = "{int(outbox_id)}" TRACE caused_by'
        if reverse:
            query += " REVERSE"
        return sorted((_operation(json.loads(s)) for s in self._core.query(query)),
                      key=lambda row: row["seq"])

    def verify_native(self):
        with self._writer:
            return self._core.verify()

    def verify(self):
        with self._writer:
            if not self.verify_native():
                return False
            # Native verify() checks every content address. Independently fold
            # the ordered addresses using this release's running-head formula.
            registry = self._core.get("_nedb.collections", "journal")
            if registry is None:
                return self._core.seq() == 0 and not self._core.head()
            initial = json.loads(registry)
            if initial["_seq"] != 0:
                return False
            head = digest(bytes(8) + initial["_hash"].encode())
            previous = None
            last_seq = 0
            for op in self.ops():
                if op["seq"] != last_seq + 1 or op["previous_hash"] != previous:
                    return False
                previous, last_seq = op["hash"], op["seq"]
                head = digest(head.encode() + last_seq.to_bytes(8, "little") + previous.encode())
            return (head == self._core.head() and previous == self._last_hash
                    and last_seq == self._core.seq() - 1)

    def tail(self, limit=30):
        limit = max(0, int(limit))
        if not limit:
            return []
        if limit > self._tail_ids.maxlen:
            return self.ops(as_of=self.head)[-limit:][::-1]
        # Resolve the selected IDs through the engine, including on warm boots
        # where 30.10.90's transient since() sequence index can be empty.
        keys = self._published[1][-limit:][::-1]
        return [_operation(json.loads(self._core.get("journal", str(key)))) for key in keys]

    def checkpoint_for_shutdown(self, report):
        if os.environ.get("NITRO_NEDB_HYDRATION", "true").lower() != "true":
            report("Hydration checkpoints are disabled. Closing the journal.")
            return
        if (self.path / ".edgesim-appending").exists():
            report("An unfinished write batch will be recovered on restart.")
            return
        from .hydration import save_checkpoint
        with self._writer:
            save_checkpoint(self._core, self.checkpoint, report)

    def close(self):
        with self._writer:
            if self._core is not None:
                self._core.flush()
                self._core = None
