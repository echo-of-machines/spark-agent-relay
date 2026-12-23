"""Read-only /proc helpers, rooted at an injectable path so tests can fake /proc."""
import os
from pathlib import Path


class Proc:
    def __init__(self, root: Path = Path('/proc')):
        self.root = Path(root)

    def _dir(self, pid: int) -> Path:
        return self.root / str(int(pid))

    def _stat_fields(self, pid: int) -> list[str]:
        """Fields after the comm, which may itself contain ') ' (so split on the last one)."""
        if int(pid) <= 0:
            raise ProcessLookupError(pid)
        try:
            text = (self._dir(pid) / 'stat').read_text()
            fields = text.rsplit(') ', 1)[1].split()
        except (OSError, IndexError, ValueError):
            raise ProcessLookupError(pid) from None
        if len(fields) < 20:
            raise ProcessLookupError(pid)
        return fields

    def exists(self, pid: int) -> bool:
        return int(pid) > 0 and (self._dir(pid) / 'stat').is_file()

    def start_time(self, pid: int) -> str:
        """Field 22 (starttime, clock ticks since boot) as the kernel prints it."""
        return self._stat_fields(pid)[19]

    def ppid(self, pid: int) -> int:
        try:
            return int(self._stat_fields(pid)[1])
        except ValueError:
            raise ProcessLookupError(pid) from None

    def exe(self, pid: int) -> Path | None:
        try:
            return Path(os.readlink(self._dir(pid) / 'exe'))
        except (OSError, ValueError):
            return None

    def cmdline(self, pid: int) -> list[str]:
        try:
            raw = (self._dir(pid) / 'cmdline').read_bytes()
        except (OSError, ValueError):
            return []
        if not raw:
            return []
        return [a.decode('utf-8', 'surrogateescape') for a in raw.rstrip(b'\0').split(b'\0')]

    def environ_var(self, pid: int, name: str) -> str | None:
        """One variable from the NUL-separated environ; nothing else is kept."""
        if not name or '=' in name or '\0' in name:
            return None
        try:
            raw = (self._dir(pid) / 'environ').read_bytes()
        except (OSError, ValueError):
            return None
        prefix = name.encode() + b'='
        for entry in raw.split(b'\0'):
            if entry.startswith(prefix):
                return entry[len(prefix):].decode('utf-8', 'surrogateescape')
        return None

    def ancestors(self, pid: int, max_depth: int = 64) -> list[int]:
        """[pid, ppid, ...]; pid 0 and 1 are never included, nor anything that has exited."""
        chain = []
        while pid > 1 and pid not in chain and len(chain) < max_depth:
            try:
                parent = self.ppid(pid)
            except ProcessLookupError:
                break
            chain.append(pid)
            pid = parent
        return chain
