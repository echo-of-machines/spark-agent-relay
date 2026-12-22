"""The one title line Spark Session Relay adds to what agents read, and small text helpers.

Pure functions, no IO. A delivered message is its title line, a newline, then the
sender's text exactly as written. A relay notice is one titled line. Text that came
from an agent or an app (titles, reasons) goes through clean(). How to answer and
the rules live in the skill, never in the message.
"""
import re
import time
import unicodedata

from spark_session_relay.model import Message, Pair, Side

MSG_DELIMITER = 'SPARK_SESSION_RELAY_MSG'          # the skill's heredoc end marker; never 'EOF', which a quoted snippet may hold
REASON_MAX = 120
_KIND = {Side.CLAUDE: 'Claude session', Side.CODEX: 'Codex task', Side.ANTIGRAVITY: 'Antigravity session'}
_DROP = set('"\'`“”„‟‘’‚‛«»‹›<>')
_WRAPPED_RE = re.compile(r'<cross-session-message((?:\s+[A-Za-z][\w-]*="[^"]*")*)\s*>\n'
                         r'([\s\S]*)\n</cross-session-message>\n?')
_ATTR_RE = re.compile(r'([A-Za-z][\w-]*)="([^"]*)"')


def clean(text: str, limit: int = 80) -> str:
    """One safe line: no control/format chars, newlines, quotes or <>; spaces collapsed; capped."""
    if not text:
        return ''
    kept = []
    for ch in str(text):
        category = unicodedata.category(ch)
        if ch in _DROP or category in ('Cf', 'Cs'):
            continue
        kept.append(' ' if category in ('Cc', 'Zl', 'Zp') else ch)
    out = ' '.join(''.join(kept).split())
    if len(out) > limit:
        out = out[:max(limit - 1, 0)].rstrip() + '…'
    return out


def body_bytes(body: str) -> int:
    return len(body.encode('utf-8', 'surrogatepass'))


def strip_cross_session(content: str) -> tuple[dict, str]:
    """Unwrap Claude's '<cross-session-message k="v" ...>\\n...\\n</cross-session-message>'."""
    match = _WRAPPED_RE.fullmatch(content)
    if not match:
        return {}, content
    return dict(_ATTR_RE.findall(match.group(1))), match.group(2)


def _who(side, name) -> str:
    return f'{_KIND[Side(side)]} "{clean(name) or "untitled"}"'


def title(sender_side: Side, sender_title: str, pair: Pair, when: float, seq: int | None = None) -> str:
    """'From Spark Session Relay [Codex task "Fix login bug" · pair 7f3a#1 · 14:32]:' (the local time of `when`)."""
    clock = time.strftime('%H:%M', time.localtime(when))
    ref = pair.short_id if seq is None else f'{pair.short_id}#{seq}'
    return f'From Spark Session Relay [{_who(sender_side, sender_title)} · pair {ref} · {clock}]:'


def message_text(pair: Pair, msg: Message, sender_title: str) -> str:
    """What the partner reads: the title line (sender, pair, send time), then the text exactly as sent."""
    return title(msg.sender, sender_title, pair, msg.created_at, msg.seq) + '\n' + msg.body


# ---- relay notices ----------------------------------------------------------------------

def _reason(text) -> str:
    return clean(text, REASON_MAX).rstrip('. ')


def _member(pair, side) -> str:
    return _who(side, pair.endpoint(Side(side)).title)


def _ended(pair, *, by=None, reason=None):
    by = str(getattr(by, 'value', by) or pair.ended_by or 'relay').lower()
    said = _reason(pair.end_reason if reason is None else reason)
    if by in {s.value for s in Side}:
        who, said = _member(pair, by), said and f'«{said}»'      # a partner's own words
    else:
        who = 'The user' if by == 'user' else 'Spark Session Relay'
    return f'{who} ended the conversation{": " + said if said else ""}.'


def _yours(pair, seq, to) -> str:
    return f'Your message {f"#{seq} " if seq is not None else ""}to {_member(pair, to)}'


def _not_delivered(pair, *, to, seq=None, reason=''):
    return (f'{_yours(pair, seq, to)} was not delivered ({_reason(reason) or "no reason given"}). '
            'Tell the user, or try once more later.')


def _restart(pair, *, to, seq=None, uncertain=False):
    if uncertain:
        return (f'{_yours(pair, seq, to)} may or may not have arrived (Spark Session Relay restarted while sending). '
                'Ask your partner before resending.')
    return f'{_yours(pair, seq, to)} was not delivered because Spark Session Relay restarted. Send it again if still needed.'


def antigravity_recovery(ref):
    return ('Do not resend or send a follow-up. It would wait behind the original message. '
            f'Ask the user to have the receiving Antigravity session run ~/.local/bin/spark-session-relay receive --ref {ref}')


def _uncertain(pair, *, to, seq, legacy=False):
    if to == Side.ANTIGRAVITY and not legacy:
        return (f'The notification for message #{seq} to {_member(pair, to)} could not be confirmed. '
                + antigravity_recovery(f'{pair.short_id}#{seq}'))
    return (f'{_yours(pair, seq, to)} may have arrived, but the handoff could not be confirmed. '
            'Do not resend. Tell the user.')


_NOTICES = {'uncertain': _uncertain, 'not_delivered': _not_delivered, 'ended': _ended, 'restart': _restart}


def notice_text(pair: Pair, kind: str, **fields) -> str:
    """'From Spark Session Relay [notice · pair 7f3a]: <one sentence>'. Fields by kind:
    ended: by ('claude'|'codex'|'user'|'relay', default pair.ended_by), reason (default pair.end_reason);
    not_delivered: to (the Side the message was for), seq, reason;
    restart: to, seq, uncertain (True: it was cut off mid-write, so it may have arrived)."""
    if kind == 'not_delivered' and fields.get('ambiguous'):
        return ('From Spark Session Relay [notice · Claude]: ambiguous native reply. Nothing was forwarded. '
                'Use spark-session-relay send --ref PAIR#N from the original message header.')
    sentence = _NOTICES.get(kind)
    if sentence is None:
        raise ValueError(f'unknown notice kind: {kind!r}')
    return f'From Spark Session Relay [notice · pair {pair.short_id}]: {sentence(pair, **fields)}'
