"""Saved answers of OpenAlex, so an interrupted run can continue without asking for them again.

Each set of WoS/Scopus files has its own file in the user folder, outside any repository. It holds
only public OpenAlex data: never the API key.
"""

import datetime
import hashlib
import json
import os
import sqlite3
import zlib
from pathlib import Path

FOLDER = Path.home() / ".bibfusion" / "progress"
MISSING = object()


def path_for(wos_paths, scopus_path):
    """Progress file of these inputs. It depends on their content, not on their name or folder."""
    digest = hashlib.sha256()
    for kind, paths in (("wos", wos_paths or []), ("scopus", [scopus_path] if scopus_path else [])):
        for path in paths:
            with open(path, "rb") as f:
                digest.update(f"{kind}:{hashlib.file_digest(f, 'sha256').hexdigest()};".encode())
    return FOLDER / f"{digest.hexdigest()[:32]}.sqlite"


def saved(path):
    """(number of saved answers, date of the last one), or None if there is nothing to resume."""
    if not path.exists():
        return None
    try:
        db = sqlite3.connect(path)
        try:
            number = db.execute("SELECT COUNT(*) FROM works").fetchone()[0]
        finally:
            db.close()
    except sqlite3.Error:
        return None
    return (number, datetime.datetime.fromtimestamp(path.stat().st_mtime)) if number else None


def _last_runs():
    try:
        runs = json.loads((FOLDER / "last_runs.json").read_text(encoding="utf-8"))
        return runs if isinstance(runs, dict) else {}
    except (OSError, ValueError):
        return {}


def _same_folder_key(folder):
    return os.path.normcase(os.path.abspath(folder))


def mark_results(path, folders):
    """Remember that the results in these folders belong to the run of this progress file."""
    runs = _last_runs()
    runs.update({_same_folder_key(folder): path.stem for folder in folders})
    FOLDER.mkdir(parents=True, exist_ok=True)
    (FOLDER / "last_runs.json").write_text(json.dumps(runs, indent=1), encoding="utf-8")


def owns_results(path, folders):
    """Whether the last run that wrote in all these folders is the one of this progress file."""
    runs = _last_runs()
    return all(runs.get(_same_folder_key(folder)) == path.stem for folder in folders)


class Progress:
    def __init__(self, path, resume=True):
        self.path = path
        path.parent.mkdir(parents=True, exist_ok=True)
        if not resume or saved(path) is None:
            for old in (path, Path(f"{path}-journal")):
                old.unlink(missing_ok=True)  # also discards a damaged file
        self._db = sqlite3.connect(path)
        self._db.execute("CREATE TABLE IF NOT EXISTS works (id TEXT PRIMARY KEY, data BLOB)")
        self._db.commit()

    def __len__(self):
        return self._db.execute("SELECT COUNT(*) FROM works").fetchone()[0]

    def get(self, work_id):
        """Saved work, None if OpenAlex does not have it, or MISSING if it was never asked."""
        row = self._db.execute("SELECT data FROM works WHERE id = ?", (work_id,)).fetchone()
        return MISSING if row is None else json.loads(zlib.decompress(row[0]))

    def put(self, work_id, work):
        self.put_many({work_id: work})

    def put_many(self, works):
        # One commit for each answer, so that not even a power cut loses what was received
        with self._db:
            self._db.executemany(
                "INSERT OR REPLACE INTO works VALUES (?, ?)",
                [(work_id, zlib.compress(json.dumps(work).encode())) for work_id, work in works.items()],
            )

    def close(self):
        self._db.close()

    def finish(self):
        """The run ended well: there is nothing left to resume."""
        self.close()
        self.path.unlink(missing_ok=True)
