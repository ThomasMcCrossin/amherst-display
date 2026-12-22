"""The saved source files: everything the database is built from, and all that has to be backed up.

``collect`` copies other projects' files in. Nothing is ever deleted from here, so a file its owner later
prunes, or a disk that is not mounted, takes nothing out of the database.
"""

from __future__ import annotations

import json
import os
import tempfile
from pathlib import Path


class Archive:
    def __init__(self, folder: Path) -> None:
        self.folder = Path(folder)

    def put(self, name: str, data: bytes) -> bool:
        """Save one file whole, readable by this user only. False when it was already the same."""
        target = self.folder / name
        if target.exists() and target.read_bytes() == data:
            return False
        for folder in reversed([target.parent, *target.parent.parents]):
            if folder == self.folder or self.folder in folder.parents:
                folder.mkdir(mode=0o700, parents=True, exist_ok=True)
        handle, temporary = tempfile.mkstemp(dir=target.parent, prefix=".new-")   # mkstemp makes it 0600
        try:
            with os.fdopen(handle, "wb") as out:
                out.write(data)
                out.flush()
                os.fsync(out.fileno())
            os.replace(temporary, target)
        except BaseException:
            Path(temporary).unlink(missing_ok=True)
            raise
        return True

    def put_json(self, name: str, value) -> bool:
        """The same value always gives the same bytes. Key order is kept: a loader may depend on it."""
        return self.put(name, (json.dumps(value, ensure_ascii=False, separators=(",", ":")) + "\n").encode())

    def read_json(self, name: str, default=None):
        path = self.folder / name
        return json.loads(path.read_bytes()) if path.exists() else default

    def files(self, pattern: str) -> list[Path]:
        """In name order, which is the order they are loaded in. Half-written files are left out."""
        return sorted((p for p in self.folder.glob(pattern) if p.is_file() and not p.name.startswith(".new-")),
                      key=self.name)

    def name(self, path: Path) -> str:
        return Path(path).relative_to(self.folder).as_posix()
