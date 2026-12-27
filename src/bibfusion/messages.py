"""Progress messages of the pipeline, with one style for the terminal and the window.

The window recognizes each line by its symbol (see gui.py), so print progress only through here.
"""

import sys
import time

import requests

SECTION, DONE, WORKING, WARNING, ERROR = "\u25cf", "\u2713", "\u2026", "!", "\u2717"

# For outputs that cannot show these symbols, such as a redirected Windows console
_PLAIN = {
    SECTION: "*", DONE: "+", WORKING: "...", ERROR: "x", "\u00b7": "-", "\u2192": "->",
}
_last = time.perf_counter()


def _print(text):
    encoding = getattr(sys.stdout, "encoding", None) or "utf-8"
    try:
        text.encode(encoding)
    except UnicodeEncodeError:
        for symbol, plain in _PLAIN.items():
            text = text.replace(symbol, plain)
        text = text.encode(encoding, "replace").decode(encoding)
    print(text, flush=True)


def duration(seconds):
    seconds = round(seconds)
    if seconds < 60:
        return f"{seconds} s"
    if seconds < 3600:
        return f"{seconds // 60} min {seconds % 60} s"
    return f"{seconds // 3600} h {seconds % 3600 // 60} min"


def count(number, singular, plural=None):
    return f"{number:,} {singular if number == 1 else plural or singular + 's'}"


def section(title):
    global _last
    _last = time.perf_counter()
    _print(f"\n{SECTION} {title}")


def working(text):
    """Announce a step that can take long, before it starts."""
    _print(f"  {WORKING} {text}")


def done(text, detail=""):
    """Report a finished step, with the time since the previous one if it is noticeable."""
    global _last
    now = time.perf_counter()
    elapsed, _last = now - _last, now
    parts = [text, detail, duration(elapsed) if elapsed >= 1 else ""]
    _print(f"  {DONE} " + " \u00b7 ".join(p for p in parts if p))


def info(text):
    _print(f"      {text}")


def warn(text):
    _print(f"  {WARNING} {text}")


def error(text):
    _print(f"  {ERROR} {text}")


def reason(exception):
    """Short reason of an error. The text of a failed request includes the URL, and with it the API key."""
    if not isinstance(exception, requests.RequestException):
        return f"{type(exception).__name__}: {exception}"
    if exception.response is not None:
        return f"HTTP error {exception.response.status_code}"
    return type(exception).__name__
