"""Single place that asks OpenAlex for works, one or in groups: retries short failures, stops on long ones and saves the answers."""

import contextlib
import threading
import time
from concurrent.futures import ThreadPoolExecutor
from urllib.parse import quote

import requests

from . import messages
from .progress import MISSING

URL = "https://api.openalex.org/works/"
TEST_WORK = "W2741809807"
HEADERS = {"User-Agent": "preprocessing-pipeline/1.0 (+OpenAlex enrichment)"}
RETRY_WAITS = (2, 5, 10, 20)  # seconds: covers a short cut of the connection
LIMIT_WAITS = (5, 10, 20, 40, 60)  # seconds: the per-second limit; the daily one takes hours
BATCH_SIZE = 100  # most works that OpenAlex sends in one answer
WORKERS = 4
PER_SECOND = 5  # single queries started each second, among all the workers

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

    work, found_out = _ask(work_id, api_key, timeout, mailto)
    if found_out and _progress is not None:
        _progress.put(saved_id, work)
    if found_out:
        time.sleep(pause)  # respects the limit of queries per second
    return work


def _ask(work_id, api_key, timeout, mailto=None):
    """(work or None, whether OpenAlex answered). Retries the short failures and raises RunInterrupted on long ones."""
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
            return None, False
        messages.warn(f"No answer from OpenAlex. Next try in {RETRY_WAITS[failures]} seconds")
        time.sleep(RETRY_WAITS[failures])
        failures += 1

    if failures or limits:
        messages.info("Connection is back")
    if work is None:
        messages.info(f"Not found in OpenAlex: {work_id}")
    return work, True


def prefetch(work_ids, api_key=None, timeout=60):
    """
    Ask for many works at once and save them, so that get_work finds them without another query.

    First in groups of 100. Then, one by one but several at the same time, those missing in the
    groups: OpenAlex finds an old DOI of a work only when it is asked for alone. Does nothing
    if the answers are not being saved. Raises RunInterrupted like get_work.
    """
    if _progress is None:
        return
    pending = [i for i in dict.fromkeys(work_ids) if _progress.get(i.lower()) is MISSING]
    if len(pending) < 2:
        return
    messages.info(f"Asking OpenAlex for {messages.count(len(pending), 'work')} in groups of {BATCH_SIZE}")

    # In a filter, these characters separate values
    simple = [i for i in pending if not set(i) & set(",|!\"")]
    dois = [i for i in simple if i.lower().startswith("doi:")]
    others = [i for i in simple if not i.lower().startswith("doi:")]
    batches = [ids[n:n + BATCH_SIZE] for ids in (dois, others) for n in range(0, len(ids), BATCH_SIZE)]
    no_groups = threading.Event()  # the daily limit of groups is used up: single queries still work
    stop = threading.Event()

    def ask_batch(ids):
        if stop.is_set() or no_groups.is_set():
            return {}
        try:
            return _ask_batch(ids, api_key, timeout, no_groups)
        except BaseException:
            stop.set()  # the rest would fail in the same way
            raise

    with ThreadPoolExecutor(WORKERS) as pool:
        for works in pool.map(ask_batch, batches):
            _progress.put_many(works)

    pending = [i for i in pending if _progress.get(i.lower()) is MISSING]
    if pending:
        messages.info(f"Asking for the other {len(pending):,} one by one")
    wait_turn = _turns(PER_SECOND)

    def ask(work_id):
        if stop.is_set():
            return None, False
        wait_turn()
        try:
            return _ask(work_id, api_key, timeout)
        except BaseException:
            stop.set()  # the rest would fail in the same way
            raise

    with ThreadPoolExecutor(WORKERS) as pool:
        for work_id, (work, found_out) in zip(pending, pool.map(ask, pending)):
            if found_out:
                _progress.put(work_id.lower(), work)


def _turns(per_second):
    lock, following = threading.Lock(), [0.0]

    def wait():
        with lock:
            now = time.monotonic()
            turn = max(now, following[0])
            following[0] = turn + 1 / per_second
        time.sleep(turn - now)

    return wait


def _ask_batch(work_ids, api_key, timeout, no_groups):
    """
    {saved id: work} of the works received. The ones that fail are left for the single queries.

    Sets no_groups if OpenAlex keeps answering that the limit is reached. Raises RunInterrupted if
    there is no connection.
    """
    is_doi = work_ids[0].lower().startswith("doi:")
    values = "|".join(i[4:] if is_doi else i for i in work_ids)
    params = {"filter": f"{'doi' if is_doi else 'openalex'}:{values}", "per-page": BATCH_SIZE}
    if api_key:
        params["api_key"] = api_key

    for wait in (*RETRY_WAITS[:3], None):
        status = None
        try:
            response = requests.get(URL.rstrip("/"), params=params, headers=HEADERS, timeout=timeout)
            status = response.status_code
            if status == 200:
                works = response.json()["results"]
                break
            if status < 500 and status not in (408, 429):
                return {}
        except (requests.RequestException, KeyError):
            pass
        if wait is None:
            if status == 429:
                if not no_groups.is_set():
                    no_groups.set()
                    messages.warn("OpenAlex does not accept more groups now. Asking for the works one by one")
            elif not _openalex_works(api_key):
                raise RunInterrupted("There is no connection with OpenAlex. Check the internet connection.")
            return {}
        time.sleep(wait)

    wanted = {i.lower() for i in work_ids}
    received = {}
    for work in works:
        name = work.get("doi") if is_doi else work.get("id")
        saved_id = ("doi:" if is_doi else "") + (name or "").lower().replace("https://doi.org/", "").rsplit(
            "openalex.org/", 1)[-1]
        # The answers in group only bring the first 100 authors
        complete = len(work.get("authorships") or []) < 100 and not work.get("is_authors_truncated")
        if saved_id in wanted and complete:
            received[saved_id] = work
    return received
