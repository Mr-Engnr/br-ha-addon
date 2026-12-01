"""No tokens, passwords or email addresses in the agent's log (Sprint D). Same rules as the api's app/security.py:
every log record is cleaned where it is made, whichever logger wrote it (aiohttp included)."""
import logging
import re

_PATTERNS = [
    (re.compile(r"[A-Za-z0-9._%+-]+@[A-Za-z0-9-]+(?:\.[A-Za-z0-9-]+)+"), "[email]"),
    (re.compile(r"eyJ[A-Za-z0-9_-]{5,}\.[A-Za-z0-9_-]{5,}\.[A-Za-z0-9_-]{5,}"), "[jwt]"),
    (re.compile(r"(?i)\bbearer\s+[A-Za-z0-9._~+/=-]+"), "Bearer [token]"),
    # key: value / key=value, but never a %s placeholder of the message itself (the value arrives as an argument)
    (re.compile(r"(?i)\b(password|passwd|secret|token|access_token|apikey|api_key)([\"']?\s*[:=]\s*[\"']?)(?!%[sdrf])([^\s&'\",}]+)"), r"\1\2[hidden]"),
]


def redact(text: str) -> str:
    for rx, repl in _PATTERNS:
        text = rx.sub(repl, text)
    return text


_installed = False


def install() -> None:
    global _installed
    if _installed:
        return
    base = logging.getLogRecordFactory()

    def factory(*args, **kwargs):
        rec = base(*args, **kwargs)
        try:
            text = rec.getMessage()                 # the whole line, so "token=%s" is caught as well
        except Exception:                           # noqa: BLE001 - a broken format: clean the parts
            if isinstance(rec.msg, str):
                rec.msg = redact(rec.msg)
            if isinstance(rec.args, tuple):
                rec.args = tuple(redact(a) if isinstance(a, str) else a for a in rec.args)
            return rec
        rec.msg, rec.args = redact(text), ()
        return rec
    logging.setLogRecordFactory(factory)
    _installed = True
