import json
import os
import tempfile
import threading
import time
from contextlib import contextmanager
from pathlib import Path
from typing import Any

from pydantic import TypeAdapter, ValidationError

from .schemas import Task

DATA_FILE = Path(__file__).resolve().parent.parent / "data" / "tasks.json"
_THREAD_LOCK = threading.Lock()
_TASKS = TypeAdapter(list[Task])


class StorageError(Exception):
    """Task storage could not be read or written safely."""


@contextmanager
def task_transaction():
    """Serialize read-modify-write operations across threads and processes."""
    with _THREAD_LOCK:
        try:
            with DATA_FILE.with_suffix('.lock').open('a+b') as handle:
                if os.name == 'nt':
                    import msvcrt
                    handle.seek(0, os.SEEK_END)
                    if handle.tell() == 0:
                        handle.write(b'\0')
                        handle.flush()
                    while True:
                        handle.seek(0)
                        try:
                            msvcrt.locking(handle.fileno(), msvcrt.LK_NBLCK, 1)
                            break
                        except OSError as exc:
                            if exc.errno not in (13, 11, 36):
                                raise
                            time.sleep(0.01)
                else:
                    import fcntl
                    fcntl.flock(handle.fileno(), fcntl.LOCK_EX)
                try:
                    yield
                finally:
                    if os.name == 'nt':
                        handle.seek(0)
                        msvcrt.locking(handle.fileno(), msvcrt.LK_UNLCK, 1)
                    else:
                        fcntl.flock(handle.fileno(), fcntl.LOCK_UN)
        except OSError as exc:
            raise StorageError('Task storage is unavailable.') from exc


def load_tasks() -> list[dict[str, Any]]:
    """Read and validate records without changing their stored representation."""
    try:
        with DATA_FILE.open('r', encoding='utf-8') as handle:
            tasks = json.load(handle)
        _TASKS.validate_json(json.dumps(tasks), strict=True)
        ids = [task['id'] for task in tasks]
        if len(ids) != len(set(ids)):
            raise ValueError('Duplicate task IDs')
        return tasks
    except FileNotFoundError:
        return []
    except (OSError, ValueError, ValidationError) as exc:
        raise StorageError('Task storage is invalid or unavailable.') from exc


def save_tasks(tasks: list[dict[str, Any]]) -> None:
    """Replace storage atomically, keeping the previous file if writing fails."""
    temporary = None
    try:
        with tempfile.NamedTemporaryFile(mode='w', encoding='utf-8', dir=DATA_FILE.parent, delete=False) as handle:
            temporary = Path(handle.name)
            json.dump(tasks, handle, indent=2)
            handle.flush()
            os.fsync(handle.fileno())
        os.replace(temporary, DATA_FILE)
    except OSError as exc:
        raise StorageError('Task storage could not be saved.') from exc
    finally:
        if temporary is not None:
            temporary.unlink(missing_ok=True)


def next_task_id(tasks: list[dict[str, Any]]) -> int:
    """Generate the next numeric ID based on the existing records."""
    return max((task['id'] for task in tasks), default=0) + 1
