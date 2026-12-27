"""Desktop window that checks every input file before it runs the BibFusion pipeline."""

import ctypes
import json
import os
import queue
import subprocess
import sys
import threading
import time
import tkinter as tk
import webbrowser
from tkinter import filedialog, messagebox, ttk

from . import credentials, messages, preflight, progress
from .modules.countries import DEFAULT_FILE as COUNTRY_FILE

SRC_DIR = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
DATA_DIR = os.path.join(os.path.dirname(SRC_DIR), "data")

FONT = "Segoe UI" if sys.platform == "win32" else "Helvetica"
BACKGROUND, CARD, BORDER = "#f4f7fb", "#ffffff", "#d3dde8"
TEXT, MUTED = "#1f2d3d", "#5a6878"
ACCENT, ACCENT_DARK = "#2f6ca3", "#255685"
HEADER, HEADER_TEXT = "#d9e7f4", "#1d4568"
# One soft color per section: exports, reference files, OpenAlex
SECTION_COLORS = ("#4a86bd", "#3d9488", "#8472b8")

ARTICLE_AUTHORS = "by: Britto, A., Robledo, S., & Zuluaga, M. (2026)"
ARTICLE_TITLE = (
    "BibFusion: A Python package to integrate, deduplicate, and harmonize exported bibliographic records "
    "from Scopus and Web of Science for bibliometric analysis"
)
ARTICLE_DOI = "https://doi.org/10.47909/ijsmc.342"

PENDING = "pending"
STATUS_STYLE = {
    # icon, text color, soft background
    preflight.OK: ("\u2713", "#1c6b41", "#e4f4ea"),
    preflight.WARNING: ("!", "#7d5200", "#fdf3dc"),
    preflight.ERROR: ("\u2715", "#ab2b32", "#fbe7e8"),
    PENDING: ("\u2022", MUTED, "#eff3f7"),
}
CHECK_DELAY_MS = 600
SIGNAL = "@@signal "  # sent every second by _worker
INTERRUPTED = 3  # exit code of _worker when it stops by itself and can be resumed
SILENCE_LIMIT = 30  # seconds without a signal before the window says so
# How each kind of line of the pipeline looks in the window (see messages.py)
LOG_TAGS = {
    messages.SECTION: "section", messages.DONE: "done", messages.WORKING: "working",
    messages.WARNING: "warning", messages.ERROR: "error",
}


def _default_data_file(name):
    path = os.path.join(DATA_DIR, name)
    return path if os.path.isfile(path) else ""


def _summarize(results):
    """Merge the results of one row (WoS accepts several files) into a status and a text."""
    for status in (preflight.ERROR, preflight.WARNING):
        found = [r for r in results if r.status == status]
        if found:
            named = len(results) > 1
            return status, "\n".join(
                f"{r.name.split(': ', 1)[-1]}: {r.message}" if named else r.message for r in found
            )
    if len(results) == 1:
        return preflight.OK, results[0].message
    return preflight.OK, f"{len(results)} files: " + ", ".join(r.message for r in results)


def _saved_progress(wos_paths, scopus_path):
    """(number of OpenAlex answers, date) kept from an interrupted run of these files, or None."""
    if not wos_paths and not scopus_path:
        return None
    try:
        return progress.saved(progress.path_for(wos_paths, scopus_path))
    except OSError:
        return None  # a file is missing or locked; its own check says so


def _explain_results(result, inputs):
    """When a run can be resumed, its own partial results are not a reason to ask."""
    if result.status != preflight.WARNING:
        return result
    wos_paths, scopus_path = inputs["wos_paths"], inputs["scopus_path"]
    path = progress.path_for(wos_paths, scopus_path)
    if progress.owns_results(path, preflight.output_dirs(wos_paths, scopus_path)):
        return preflight.CheckResult(result.name, preflight.OK, "Ready to continue")
    text = "The results now in this folder will be replaced. Your saved progress is kept."
    return preflight.CheckResult(result.name, preflight.WARNING, text)


class App:
    def __init__(self, root):
        self.root = root
        self.events = queue.Queue()
        self.process = None
        self.stopped = False
        # Each field is checked on its own, so the order in which they are filled does not matter
        self.check_ids = dict.fromkeys(preflight.FIELDS, 0)  # results of older checks are ignored
        self.timers = {}
        self.results = {}  # field: its results; a field being checked is not here
        self.start_requested = False
        self.start_over = False
        self.saved_progress = None  # of the chosen files: (number of answers, date)
        self.run_inputs = None
        self.run_had_key = False
        self.last_error = ""
        self.started_at = None
        self.last_signal = None
        self.source = ""
        self.rows = {}

        self.vars = {
            "wos": tk.StringVar(),
            "scopus": tk.StringVar(),
            "scimago": tk.StringVar(value=_default_data_file("scimago.csv")),
            "country": tk.StringVar(value=str(COUNTRY_FILE)),
            "api_key": tk.StringVar(),
        }
        self.saved_key = self._load_key()
        self.vars["api_key"].set(self.saved_key or os.getenv("OPENALEX_API_KEY", ""))
        self.remember = tk.BooleanVar(value=bool(self.saved_key))
        self._build()
        for field, var in self.vars.items():
            var.trace_add("write", lambda *_, field=field: self._input_changed(field))
        root.protocol("WM_DELETE_WINDOW", self._close)
        root.after(100, self._poll)
        self.check()

    # ---------- OpenAlex key ----------

    def _load_key(self):
        try:
            return credentials.load()
        except (OSError, UnicodeDecodeError):
            return ""

    def _store_key(self, key):
        """Save the key in the Windows Credential Manager, or delete the saved one if key is empty."""
        if key == self.saved_key:
            return
        try:
            credentials.save(key) if key else credentials.delete()
        except OSError as e:
            action = "saved" if key else "deleted"
            messagebox.showerror("BibFusion", f"The key could not be {action}: {e}", parent=self.root)
            return
        self.saved_key = key
        self._show_saved_key()

    def _show_saved_key(self):
        self.forget_button.configure(state="normal" if self.saved_key else "disabled")

    def _remember_changed(self):
        if self.remember.get():
            self._store_accepted_key()
        else:
            self._store_key("")

    def _store_accepted_key(self):
        accepted = any(r.status == preflight.OK for r in self.results.get("api_key", []))
        if self.remember.get() and accepted:
            self._store_key(self._read_inputs()["api_key"])

    def _forget_key(self):
        self.remember.set(False)
        self._store_key("")
        if not self.saved_key:
            self.vars["api_key"].set("")

    # ---------- layout ----------

    def _px(self, value):
        return round(value * self.root.winfo_fpixels("1i") / 96)

    def _build_styles(self):
        style = ttk.Style(self.root)
        style.theme_use("clam")
        style.configure(".", background=BACKGROUND, foreground=TEXT, font=(FONT, 10))
        style.configure("Card.TFrame", background=CARD, bordercolor=BORDER, relief="solid", borderwidth=1)
        style.configure("Inner.TFrame", background=CARD)
        style.configure("Card.TLabel", background=CARD)
        style.configure("Muted.TLabel", background=CARD, foreground=MUTED, font=(FONT, 9))
        style.configure("Field.TLabel", background=CARD, font=(FONT, 10, "bold"))
        style.configure("Section.TLabel", background=CARD, font=(FONT, 12, "bold"))
        style.configure("Subtitle.TLabel", foreground=MUTED)
        style.configure("Citation.TLabel", foreground=MUTED, font=(FONT, 8))
        style.configure("Link.TLabel", foreground=ACCENT, font=(FONT, 8, "underline"))
        style.configure("Summary.TLabel", font=(FONT, 10, "bold"))
        style.configure("TEntry", fieldbackground=CARD, bordercolor=BORDER, lightcolor=CARD, padding=5)
        style.map("TEntry", bordercolor=[("focus", ACCENT)], lightcolor=[("focus", ACCENT)])
        style.configure("TButton", background=CARD, bordercolor=BORDER, lightcolor=CARD, darkcolor=CARD,
                        padding=(12, 5))
        style.map("TButton", background=[("disabled", BACKGROUND), ("active", "#e8edf4")],
                  foreground=[("disabled", "#8a94a1")])
        style.map("Small.TButton", background=[("disabled", CARD), ("active", "#e8edf4")])
        style.configure("Accent.TButton", background=ACCENT, foreground="white", bordercolor=ACCENT,
                        lightcolor=ACCENT, darkcolor=ACCENT, font=(FONT, 11, "bold"), padding=(24, 8))
        style.map("Accent.TButton",
                  background=[("disabled", "#c3cbd6"), ("active", ACCENT_DARK)],
                  bordercolor=[("disabled", "#c3cbd6")], lightcolor=[("disabled", "#c3cbd6")],
                  darkcolor=[("disabled", "#c3cbd6")], foreground=[("disabled", "#4f5a67")])
        style.configure("Small.TButton", font=(FONT, 9), padding=(8, 2))
        style.configure("TCheckbutton", background=CARD)
        style.map("TCheckbutton", background=[("active", CARD)])
        style.configure("TSeparator", background=BORDER)
        style.configure("Horizontal.TProgressbar", background=ACCENT, troughcolor="#dfe8f1",
                        bordercolor="#dfe8f1", lightcolor=ACCENT, darkcolor=ACCENT)

    def _build(self):
        self._build_styles()
        self.root.title("BibFusion")
        self.root.configure(background=BACKGROUND)
        width = min(self._px(860), self.root.winfo_screenwidth())
        height = min(self._px(730), self.root.winfo_screenheight() - self._px(80))
        self.root.geometry(f"{width}x{height}")
        self.root.minsize(min(self._px(730), width), min(self._px(690), height))
        self._build_citation()
        self.setup_page = self._build_setup_page()
        self.run_page = self._build_run_page()
        self._show(self.setup_page)

    def _build_citation(self):
        """Footer of every page: the article to cite, with its DOI as a link."""
        bar = ttk.Frame(self.root, padding=(self._px(24), 0, self._px(24), self._px(8)))
        bar.pack(side="bottom", fill="x")
        ttk.Separator(bar).pack(fill="x", pady=(0, self._px(5)))
        line = ttk.Frame(bar)
        line.pack(fill="x")
        ttk.Label(line, text=ARTICLE_AUTHORS, style="Citation.TLabel").pack(side="left")
        link = ttk.Label(line, text=ARTICLE_DOI, style="Link.TLabel", cursor="hand2", takefocus=True)
        link.pack(side="left", padx=self._px(8))
        for event in ("<Button-1>", "<Return>"):
            link.bind(event, lambda _: webbrowser.open(ARTICLE_DOI))
        title = ttk.Label(bar, text=ARTICLE_TITLE, style="Citation.TLabel")
        title.pack(fill="x")
        title.bind("<Configure>", lambda e: title.configure(wraplength=e.width))

    def _show(self, page):
        for other in (self.setup_page, self.run_page):
            other.pack_forget()
        page.pack(fill="both", expand=True)

    def _page(self, title, subtitle):
        """A page with a colored header. Returns the page, its body and the header parts."""
        page = ttk.Frame(self.root)
        header = tk.Frame(page, background=HEADER, padx=self._px(24), pady=self._px(9))
        header.pack(fill="x")
        title_label = tk.Label(header, text=title, background=HEADER, foreground=HEADER_TEXT,
                               font=(FONT, 18, "bold"), borderwidth=0)
        title_label.pack(anchor="w")
        subtitle_label = tk.Label(header, text=subtitle, background=HEADER, foreground=TEXT,
                                  font=(FONT, 10), borderwidth=0)
        subtitle_label.pack(anchor="w")
        body = ttk.Frame(page, padding=(self._px(24), self._px(12), self._px(24), self._px(8)))
        body.pack(fill="both", expand=True)
        return page, body, (header, title_label, subtitle_label)

    def _color_run_header(self, foreground, background):
        for widget in self.run_header:
            widget.configure(background=background)
        self.run_title.configure(foreground=foreground)

    def _card(self, body, title, hint, color):
        outer = ttk.Frame(body, style="Card.TFrame", padding=1)
        outer.pack(fill="x", pady=(0, self._px(9)))
        tk.Frame(outer, background=color, width=self._px(5)).pack(side="left", fill="y")
        card = ttk.Frame(outer, style="Inner.TFrame", padding=(self._px(14), self._px(7)))
        card.pack(side="left", fill="both", expand=True)
        card.columnconfigure(1, weight=1)
        head = ttk.Frame(card, style="Inner.TFrame")
        head.grid(row=0, column=0, columnspan=3, sticky="ew", pady=(0, self._px(4)))
        ttk.Label(head, text=title, style="Section.TLabel", foreground=color).pack(side="left")
        ttk.Label(head, text=hint, style="Muted.TLabel").pack(side="left", padx=self._px(10))
        return card, head

    def _row(self, card, index, field, label, button=None):
        """One input: label, entry, optional widget on the right, and its status below."""
        row = index * 2 + 1
        ttk.Label(card, text=label, style="Field.TLabel", width=16).grid(row=row, column=0, sticky="w")
        entry = ttk.Entry(card, textvariable=self.vars[field], show="\u2022" if field == "api_key" else "")
        entry.grid(row=row, column=1, sticky="ew")
        if button:
            button.grid(row=row, column=2, padx=(self._px(8), 0))
        status = ttk.Label(card, style="Muted.TLabel", padding=(self._px(6), 1))
        status.grid(row=row + 1, column=1, columnspan=2, sticky="ew", pady=(self._px(2), self._px(5)))
        status.bind("<Configure>", lambda e: status.configure(wraplength=e.width - self._px(14)))
        self.rows[field] = status
        return entry

    def _browse_button(self, card, field, extension):
        def browse():
            options = {"parent": self.root, "filetypes": [(f"{extension} files", f"*{extension}")]}
            if field == "wos":
                chosen = ";".join(filedialog.askopenfilenames(**options))
            else:
                chosen = filedialog.askopenfilename(**options)
            if chosen:
                self.vars[field].set(chosen)

        return ttk.Button(card, text="Browse\u2026", command=browse)

    def _build_setup_page(self):
        page, body, _ = self._page("BibFusion", "Merge and enrich your Web of Science and Scopus exports.")

        card, _ = self._card(
            body, "1. Your exports", "Select at least one. WoS accepts several files.", SECTION_COLORS[0]
        )
        self._row(card, 0, "wos", "WoS (.txt)", self._browse_button(card, "wos", ".txt"))
        self._row(card, 1, "scopus", "Scopus (.csv)", self._browse_button(card, "scopus", ".csv"))

        card, _ = self._card(body, "2. Reference files", "Both are required.", SECTION_COLORS[1])
        self._row(card, 0, "scimago", "Scimago (.csv)", self._browse_button(card, "scimago", ".csv"))
        self._row(card, 1, "country", "Country (.csv)", self._browse_button(card, "country", ".csv"))

        card, head = self._card(body, "3. OpenAlex", "Adds authors, ORCID and references.", SECTION_COLORS[2])
        show = tk.BooleanVar()
        toggle = ttk.Checkbutton(card, text="Show", variable=show)
        key = self.key_entry = self._row(card, 0, "api_key", "API key", toggle)
        toggle.configure(command=lambda: key.configure(show="" if show.get() else "\u2022"))

        self.forget_button = ttk.Button(
            head, text="Delete saved key", style="Small.TButton", command=self._forget_key
        )
        self._show_saved_key()
        if credentials.AVAILABLE:
            self.forget_button.pack(side="right")
            ttk.Checkbutton(
                head, text="Remember key on this PC", variable=self.remember, command=self._remember_changed
            ).pack(side="right", padx=self._px(10))

        # Shown only if an interrupted run of the chosen files can be resumed
        self.saved_row = ttk.Frame(body)
        ttk.Button(self.saved_row, text="Start over", style="Small.TButton", command=self._start_over).pack(side="right")
        self.saved_label = ttk.Label(self.saved_row, style="Summary.TLabel", foreground=ACCENT_DARK)
        self.saved_label.pack(side="left")

        footer = self.setup_footer = ttk.Frame(body)
        footer.pack(fill="x", pady=(self._px(2), 0))
        self.start_button = ttk.Button(
            footer, text="Start", style="Accent.TButton", command=self.start, state="disabled"
        )
        self.start_button.pack(side="right", padx=(self._px(12), 0))
        self.check_button = ttk.Button(footer, text="Check again", command=self.check)
        self.check_button.pack(side="right")
        self.summary = ttk.Label(footer, style="Summary.TLabel")
        self.summary.pack(side="left", fill="x", expand=True)
        self.summary.bind("<Configure>", lambda e: self.summary.configure(wraplength=e.width))
        return page

    def _build_run_page(self):
        page, body, self.run_header = self._page("Running", "")
        _, self.run_title, self.run_step = self.run_header
        self.progress = ttk.Progressbar(body, mode="indeterminate")
        self.progress.pack(fill="x")
        self.activity = ttk.Label(body, style="Summary.TLabel")
        self.activity.pack(anchor="w", pady=(self._px(8), 0))
        self.elapsed = ttk.Label(body, style="Subtitle.TLabel")
        self.elapsed.pack(anchor="w", pady=(0, self._px(8)))

        # Packed before the log so that a small window never hides the buttons
        footer = ttk.Frame(body)
        footer.pack(side="bottom", fill="x", pady=(self._px(12), 0))
        self.back_button = ttk.Button(footer, text="Back to files", command=self._back)
        self.back_button.pack(side="left")
        self.stop_button = ttk.Button(footer, text="Stop", command=self.stop)
        self.stop_button.pack(side="right")
        self.open_button = ttk.Button(
            footer, text="Open results", style="Accent.TButton", command=self._open_results
        )
        self.resume_button = ttk.Button(footer, text="Resume", style="Accent.TButton", command=self._resume)

        box = ttk.Frame(body, style="Card.TFrame", padding=1)
        box.pack(fill="both", expand=True)
        scroll = ttk.Scrollbar(box)
        scroll.pack(side="right", fill="y")
        self.log = tk.Text(box, wrap="word", state="disabled", relief="flat", background=CARD, foreground=TEXT,
                           font=(FONT, 10), spacing1=self._px(3),
                           padx=self._px(10), pady=self._px(8), height=5, yscrollcommand=scroll.set)
        self.log.pack(side="left", fill="both", expand=True)
        scroll.configure(command=self.log.yview)
        self.log.tag_configure("section", foreground=HEADER_TEXT, font=(FONT, 12, "bold"), spacing1=self._px(6))
        self.log.tag_configure("done", foreground=STATUS_STYLE[preflight.OK][1])
        self.log.tag_configure("working", foreground=ACCENT)
        self.log.tag_configure("warning", foreground=STATUS_STYLE[preflight.WARNING][1])
        self.log.tag_configure("error", foreground=STATUS_STYLE[preflight.ERROR][1])
        self.log.tag_configure("detail", foreground=MUTED)
        return page

    def _log(self, *chunks):
        """Add text to the log. Each chunk is a (text, tag) pair."""
        at_end = self.log.yview()[1] >= 0.999  # do not move the text while the user reads above
        self.log.configure(state="normal")
        for text, tag in chunks:
            self.log.insert("end", text, tag)
        self.log.configure(state="disabled")
        if at_end:
            self.log.see("end")

    # ---------- inputs ----------

    def _read_inputs(self):
        def clean(text):
            # "Copy as path" in Windows adds quotes
            text = text.strip().strip('"').strip()
            return os.path.abspath(text) if text else ""

        values = {field: var.get() for field, var in self.vars.items()}
        return {
            "wos_paths": [p for p in map(clean, values["wos"].split(";")) if p],
            "scopus_path": clean(values["scopus"]),
            "scimago_path": clean(values["scimago"]),
            "country_path": clean(values["country"]),
            "api_key": preflight.clean_key(values["api_key"]),
        }

    def _input_changed(self, field):
        if self.process:
            return  # the key is cleared while running; checks would touch the results being written
        # The results folder is next to the exports
        for affected in (field, "output") if field in ("wos", "scopus") else (field,):
            self._forget_result(affected)
            # Wait for a pause in the typing
            self.timers[affected] = self.root.after(CHECK_DELAY_MS, self._check_field, affected)
        self.start_requested = False
        self._refresh()

    # ---------- checks ----------

    def check(self, then_start=False):
        """Check every field again."""
        self.start_requested = then_start
        for field in preflight.FIELDS:
            self._check_field(field)
        self._refresh()

    def _forget_result(self, field):
        self.check_ids[field] += 1
        self.results.pop(field, None)
        if field in self.timers:
            self.root.after_cancel(self.timers.pop(field))
        if field in self.rows:
            self._set_status(field, PENDING, "Checking\u2026")

    def _check_field(self, field):
        self._forget_result(field)
        check_id = self.check_ids[field]
        inputs = self._read_inputs()

        def work():
            saved = None
            try:
                results = preflight.check_field(field, **inputs)
                if field == "output":
                    saved = _saved_progress(inputs["wos_paths"], inputs["scopus_path"])
                    if saved:
                        results = [_explain_results(r, inputs) for r in results]
            except Exception as e:
                results = [preflight.CheckResult(field, preflight.ERROR, f"Unexpected error: {e}")]
            self.events.put(("checked", (field, check_id, results, saved)))

        threading.Thread(target=work, daemon=True).start()

    def _set_status(self, field, status, message):
        icon, color, background = STATUS_STYLE[status]
        self.rows[field].configure(text=f"{icon}  {message}", foreground=color, background=background)

    def _on_checked(self, field, check_id, results, saved=None):
        if check_id != self.check_ids[field]:
            return
        self.results[field] = results
        if field in self.rows:
            if results:
                self._set_status(field, *_summarize(results))
            else:
                self._set_status(field, PENDING, "Not selected")
        if field == "api_key":
            self._store_accepted_key()
        elif field == "output":  # both depend only on the exports
            self._show_saved_progress(saved)
        self._refresh()

    def _show_saved_progress(self, saved):
        self.saved_progress = saved
        self.start_button.configure(text="Resume" if saved else "Start")
        if saved:
            queries, date = saved
            self.saved_label.configure(
                text=f"Saved progress: {messages.count(queries, 'OpenAlex query', 'OpenAlex queries')}, {date:%Y-%m-%d %H:%M}"
            )
            self.saved_row.pack(fill="x", pady=(0, self._px(4)), before=self.setup_footer)
        else:
            self.saved_row.pack_forget()

    def _refresh(self):
        """Update the summary and the Start button. Start only if every field has a recent result."""
        self.start_button.configure(state="disabled")
        if len(self.results) < len(preflight.FIELDS):
            self.summary.configure(text="Checking\u2026", foreground=MUTED)
            return
        then_start, self.start_requested = self.start_requested, False
        problems = [f for f in preflight.FIELDS if preflight.has_errors(self.results[f])]
        red = STATUS_STYLE[preflight.ERROR][1]
        if not self.results["wos"] and not self.results["scopus"]:
            self.summary.configure(text="To start, select a WoS or Scopus file.", foreground=MUTED)
        elif problems == ["output"]:
            self.summary.configure(text=self.results["output"][0].message, foreground=red)
        elif problems:
            names = {"wos": "WoS", "scopus": "Scopus", "scimago": "Scimago", "country": "Country",
                     "output": "results folder", "api_key": "API key"}
            self.summary.configure(text=f"Before starting, fix: {', '.join(names[f] for f in problems)}.", foreground=red)
        else:
            notes = [r.message for r in self.results["output"] if r.status == preflight.WARNING]
            self.summary.configure(text=" ".join(["Ready to resume." if self.saved_progress else "Ready to start."] + notes), foreground=STATUS_STYLE[preflight.OK][1])
            self.start_button.configure(state="normal")
            if then_start:
                self._run(self._read_inputs())

    # ---------- run ----------

    def start(self):
        # Check again: a file may have been moved or opened in Excel since the last check
        self.start_over = False
        self.check(then_start=True)

    def _start_over(self):
        text = (
            "Delete the saved progress of these files and ask OpenAlex for everything again?\n\n"
            "The results now in the folder will be replaced."
        )
        if messagebox.askyesno("BibFusion", text, parent=self.root):
            self.start_over = True
            self.check(then_start=True)

    def _resume(self):
        self._show(self.setup_page)
        if self.run_had_key and not self._read_inputs()["api_key"]:
            self.check()
            messagebox.showinfo("BibFusion", "Paste the API key again and press Resume.", parent=self.root)
            self.key_entry.focus_set()
        else:
            self.start()

    def _run(self, inputs):
        warnings = [
            r for field, results in self.results.items() for r in results
            # "Start over" already asked about the results
            if r.status == preflight.WARNING and not (field == "output" and self.start_over)
        ]
        if warnings:
            resuming = self.saved_progress and not self.start_over
            text = "\n\n".join(f"{w.name}: {w.message}" for w in warnings)
            if not messagebox.askyesno("BibFusion", f"{text}\n\n{'Resume' if resuming else 'Start'} anyway?", parent=self.root):
                return
        arguments = {
            "path_wos": inputs["wos_paths"] or None,
            "path_scopus": inputs["scopus_path"] or None,
            "path_scimago": inputs["scimago_path"],
            "path_country": inputs["country_path"],
            "API_KEY_OPENALEX": inputs["api_key"] or None,
            "resume": not self.start_over,
        }
        env = dict(os.environ, PYTHONIOENCODING="utf-8", PYTHONUNBUFFERED="1")
        env["PYTHONPATH"] = os.pathsep.join(filter(None, [SRC_DIR, env.get("PYTHONPATH")]))
        try:
            self.process = subprocess.Popen(
                [sys.executable, "-m", "bibfusion._worker"],
                stdin=subprocess.PIPE, stdout=subprocess.PIPE, stderr=subprocess.PIPE,
                encoding="utf-8", errors="replace", env=env,
                creationflags=getattr(subprocess, "CREATE_NO_WINDOW", 0),
            )
        except OSError as e:
            messagebox.showerror("BibFusion", f"The process could not start: {e}", parent=self.root)
            return

        # Without "remember", the key is used once: it goes to the process and leaves the window
        if not self.remember.get() and inputs["api_key"] != os.getenv("OPENALEX_API_KEY"):
            self.vars["api_key"].set("")
        self.run_had_key = bool(inputs["api_key"])
        self.last_error = ""
        self.run_inputs = {k: v for k, v in inputs.items() if k != "api_key"}
        self.stopped = False
        self.started_at = self.last_signal = time.monotonic()
        self.requests_sent = 0
        self.source = ""
        self.log.configure(state="normal")
        self.log.delete("1.0", "end")
        self.log.configure(state="disabled")
        self.run_title.configure(text="Running")
        self._color_run_header(HEADER_TEXT, HEADER)
        self.run_step.configure(text="Starting\u2026")
        self.open_button.pack_forget()
        self.resume_button.pack_forget()
        self.stop_button.pack(side="right")
        self.back_button.configure(state="disabled")
        self.progress.configure(mode="indeterminate", value=0)
        self._show(self.run_page)
        self._tick()
        threading.Thread(target=self._follow, args=(self.process, arguments), daemon=True).start()

    def _tick(self):
        """Refresh the activity line. The bar moves only while the process keeps sending signals."""
        if not self.process:
            return
        now = time.monotonic()
        silence = int(now - self.last_signal)
        if silence < SILENCE_LIMIT:
            self.progress.step(4)
            dots = "." * (int(now * 2) % 4)
            self.activity.configure(text=f"Still running{dots}", foreground=STATUS_STYLE[preflight.OK][1])
        else:
            self.activity.configure(
                text=f"No signal from the process for {silence} seconds. It may be busy or blocked.",
                foreground=STATUS_STYLE[preflight.WARNING][1],
            )
        text = f"Elapsed time: {self._elapsed_time()}"
        if self.requests_sent:
            text += f"  \u00b7  OpenAlex queries: {self.requests_sent:,}"
        self.elapsed.configure(text=text)
        self.root.after(100, self._tick)

    def _elapsed_time(self):
        minutes, seconds = divmod(int(time.monotonic() - self.started_at), 60)
        return f"{minutes // 60}:{minutes % 60:02}:{seconds:02}"

    def _follow(self, process, arguments):
        # The key goes through stdin, so it never shows in the process list
        try:
            with process.stdin as stdin:
                json.dump(arguments, stdin)
        except OSError:
            pass  # the child already ended; its output says why
        key = arguments["API_KEY_OPENALEX"]

        def read(stream):
            for line in stream:
                if line.startswith(SIGNAL):
                    self.events.put(("signal", int(line[len(SIGNAL):])))
                else:
                    # Some error messages include the request URL, which carries the key
                    self.events.put(("log", line.replace(key, "***") if key else line))

        errors = threading.Thread(target=read, args=(process.stderr,), daemon=True)
        errors.start()
        read(process.stdout)
        errors.join()
        code = process.wait()
        saved = _saved_progress(arguments["path_wos"], arguments["path_scopus"]) if code else None
        self.events.put(("finished", (code, saved)))

    def _on_signal(self, requests_sent):
        self.last_signal = time.monotonic()
        self.requests_sent = requests_sent

    def _on_log(self, line):
        symbol, _, text = line.strip().partition(" ")
        tag = LOG_TAGS.get(symbol)
        if not tag:
            self._log((line, "detail" if line.startswith("      ") else ""))
            return
        if tag == "section":
            self._log((f"{text}\n", tag))
            self.source = text
            self.run_step.configure(text=text)
            return
        # Only the symbol of a finished step is colored, and its counts and time are dimmed
        if tag == "done":
            main, dot, detail = text.partition(" \u00b7 ")
            self._log((f"   {symbol}  ", tag), (main, ""), (f"{dot}{detail}\n", "detail"))
        else:
            self._log((f"   {symbol}  {text}\n", tag))
        if tag == "error":
            self.last_error = text
        if tag in ("done", "working"):
            self.run_step.configure(text=f"{self.source}: {text}")

    def _on_finished(self, code, saved):
        self.process = None
        self.progress.configure(mode="determinate", value=0 if code or self.stopped else 100)
        self.activity.configure(text="")
        self.elapsed.configure(text=f"Total time: {self._elapsed_time()}")
        self.stop_button.pack_forget()
        self.back_button.configure(state="normal")
        kept = "The results are incomplete."
        if saved:
            kept = f"Your progress is saved: {messages.count(saved[0], 'OpenAlex query', 'OpenAlex queries')}."
            self.resume_button.pack(side="right")
        if self.stopped:
            title, status, text = "Stopped", preflight.WARNING, kept
        elif code == INTERRUPTED:
            title, status, text = "Paused", preflight.WARNING, f"{self.last_error} {kept}"
        elif code:
            title, status, text = "Failed", preflight.ERROR, "The last lines below show the error."
        else:
            title, status, text = "Finished", preflight.OK, "Your tables are ready."
            self.open_button.pack(side="right")
            self._log(("Results\n", "section"), *((f"      {folder}\n", "detail") for folder in self._result_dirs()))
        self.run_title.configure(text=title)
        self._color_run_header(*STATUS_STYLE[status][1:])
        self.run_step.configure(text=text)
        self.root.bell()

    def _result_dirs(self):
        return preflight.output_dirs(self.run_inputs["wos_paths"], self.run_inputs["scopus_path"])

    def _open_results(self):
        # With both sources, the last WoS-side folder holds the merged canonical tables
        dirs = self._result_dirs()
        both = self.run_inputs["wos_paths"] and self.run_inputs["scopus_path"]
        folder = dirs[2] if both else dirs[0]
        try:
            if sys.platform == "win32":
                os.startfile(folder)
            else:
                subprocess.Popen(["open" if sys.platform == "darwin" else "xdg-open", folder])
        except OSError as e:
            messagebox.showerror("BibFusion", f"The folder could not be opened: {e}", parent=self.root)

    def _back(self):
        self._show(self.setup_page)
        self.check()

    def stop(self):
        if self.process and messagebox.askyesno("BibFusion", "Stop the process? You can resume it later.", parent=self.root):
            if self.process:  # it may have ended while the question was open
                self.stopped = True
                self.process.terminate()

    def _close(self):
        if self.process:
            if not messagebox.askyesno("BibFusion", "The process is running. Stop it and close? You can resume it later.", parent=self.root):
                return
            if self.process:
                self.process.terminate()
        self.root.destroy()

    # ---------- events from the worker threads ----------

    def _poll(self):
        # Reschedule first: a message box below blocks this call but must not stop the loop
        self.root.after(100, self._poll)
        handlers = {
            "checked": lambda data: self._on_checked(*data),
            "log": self._on_log,
            "signal": self._on_signal,
            "finished": lambda data: self._on_finished(*data),
        }
        for _ in range(500):
            try:
                kind, data = self.events.get_nowait()
            except queue.Empty:
                return
            handlers[kind](data)


def main():
    if sys.platform == "win32":
        try:
            ctypes.windll.shcore.SetProcessDpiAwareness(1)  # sharp text on scaled screens
        except (AttributeError, OSError):
            pass
    root = tk.Tk()
    App(root)
    root.mainloop()


if __name__ == "__main__":
    main()
