"""Single place that asks OpenAlex for works: retries short failures, stops on long ones and saves the answers."""

import contextlib
import time
from urllib.parse import quote

import requests

from . import messages
from .progress import MISSING

URL = "https://api.openalex.org/works/"
TEST_WORK = "W2741809807"
HEADERS = {"User-Agent": "preprocessing-pipeline/1.0 (+OpenAlex enrichment)"}
RETRY_WAITS = (2, 5, 10, 20)  # seconds: covers a short cut of the connection
LIMIT_WAITS = (5, 10, 20, 40, 60)  # seconds: the per-second limit; the daily one takes hours

_progress = None


class RunInterrupted(Exception):
    """The run cannot continue now, but what was received is saved and it can be resumed."""


@contextlib.contextmanager
def saving_to(progress):
    """Save every answer in this Progress, and reuse the ones it already has."""
    global _progress
    _progress = progress
    try:
        yield
    finally:
        _progress = None


def _request(work_id, api_key, timeout, mailto=None):
    params = {k: v for k, v in (("api_key", api_key), ("mailto", mailto)) if v}
    return requests.get(URL + quote(work_id, safe=":/"), params=params, headers=HEADERS, timeout=timeout)


def _openalex_works(api_key):
    try:
        response = _request(TEST_WORK, api_key, 15)
        # The content matters: the login page of a public network also answers "ok"
        return response.ok and "id" in response.json()
    except requests.RequestException:
        return False


def get_work(work_id, api_key=None, timeout=60, pause=0.5, mailto=None):
    """
    Work with this id ("W123" or "doi:10.1/x"), or None if OpenAlex does not have it.

    Raises RunInterrupted if there is no connection, the query limit is reached or the key is rejected:
    going on would silently leave the rest of the data incomplete.
    """
    saved_id = work_id.lower()
    if _progress is not None:
        work = _progress.get(saved_id)
        if work is not MISSING:
            return work

    failures = limits = 0
    while True:
        problem = None
        try:
            response = _request(work_id, api_key, timeout, mailto)
            status = response.status_code
            if status == 200:
                work = response.json()
                break
        except requests.RequestException as e:  # includes an answer cut before its end
            problem, status = messages.reason(e), None

        if status in (401, 403):
            raise RunInterrupted("OpenAlex rejected the API key.")
        if status == 429:
            if limits == len(LIMIT_WAITS):
                raise RunInterrupted("The OpenAlex query limit is used up. Try again later, or tomorrow.")
            messages.warn(f"OpenAlex asks to slow down. Next try in {LIMIT_WAITS[limits]} seconds")
            time.sleep(LIMIT_WAITS[limits])
            limits += 1
            continue
        if status is not None and status < 500 and status != 408:
            work = None
            break

        if failures == len(RETRY_WAITS):
            if not _openalex_works(api_key):
                raise RunInterrupted("There is no connection with OpenAlex. Check the internet connection.")
            # Only this work fails. It is not saved, so a later run asks for it again
            messages.warn(f"OpenAlex could not send {work_id} ({problem or f'HTTP error {status}'}). Skipped")
            return None
        messages.warn(f"No answer from OpenAlex. Next try in {RETRY_WAITS[failures]} seconds")
        time.sleep(RETRY_WAITS[failures])
        failures += 1

    if failures or limits:
        messages.info("Connection is back")
    if work is None:
        messages.info(f"Not found in OpenAlex: {work_id}")
    if _progress is not None:
        _progress.put(saved_id, work)
    time.sleep(pause)  # respects the limit of queries per second
    return work
