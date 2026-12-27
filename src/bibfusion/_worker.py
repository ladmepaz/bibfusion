"""Child process of the GUI: reads the preprocessing_df arguments as JSON from stdin and runs it.

The pipeline output goes to stdout. The original stderr carries a signal every second, so the
window can show that this process is really working even when the pipeline prints nothing.
"""

import json
import sys
import threading
import time

import requests

from .pipeline import preprocessing_df

SIGNAL = "@@signal "
_sent = 0


def _count_requests():
    send = requests.Session.send

    def counted(*args, **kwargs):
        global _sent
        _sent += 1
        return send(*args, **kwargs)

    requests.Session.send = counted


def _signal(stream, wait=time.sleep):
    while True:
        stream.write(f"{SIGNAL}{_sent}\n")
        stream.flush()
        wait(1)


def main():
    signals, sys.stderr = sys.stderr, sys.stdout
    _count_requests()
    threading.Thread(target=_signal, args=(signals,), daemon=True).start()
    preprocessing_df(**json.load(sys.stdin))


if __name__ == "__main__":
    main()
