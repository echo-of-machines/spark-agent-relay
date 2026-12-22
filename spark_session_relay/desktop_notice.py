"""Personal reminder for the desktop window, independent of relay notifications."""
from calendar import monthrange
from datetime import datetime
import json
import logging

from spark_session_relay.store import atomic_json_write


def hidden(path, now=None):
    """An unreadable or invalid preference leaves the reminder enabled."""
    try:
        until = json.loads(path.read_text(encoding='utf-8'))['hide_until']
    except (OSError, ValueError, KeyError, TypeError, RecursionError):
        return False
    current = (now or datetime.now()).timestamp()
    # Allow for a 31-day month and a daylight saving change, never an indefinite opt-out.
    return type(until) in (int, float) and current < until <= current + 32 * 86400


def hide_for_month(path, now=None):
    """Expire at the same local time next month, clamping to its last day."""
    now = now or datetime.now()
    month = now.month % 12 + 1
    year = now.year + (month == 1)
    day = min(now.day, monthrange(year, month)[1])
    until = now.replace(year=year, month=month, day=day)
    try:
        path.parent.mkdir(mode=0o700, parents=True, exist_ok=True)
        atomic_json_write(path, {'hide_until': until.timestamp()})
    except OSError as error:
        logging.getLogger(__name__).warning('Could not save the close reminder preference: %s', error)
