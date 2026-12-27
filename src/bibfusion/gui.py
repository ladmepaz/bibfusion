"""Desktop window that checks every input file before it runs the BibFusion pipeline."""

import ctypes
import json
import os
import queue
import re
import subprocess
import sys
import threading
import time
import tkinter as tk
from tkinter import filedialog, messagebox, ttk

from . import preflight

SRC_DIR = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
DATA_DIR = os.path.join(os.path.dirname(SRC_DIR), "data")

FONT = "Segoe UI" if sys.platform == "win32" else "Helvetica"
BACKGROUND, CARD, BORDER = "#f3f5f8", "#ffffff", "#d5dbe3"
TEXT, MUTED = "#1b2430", "#5c6877"
ACCENT, ACCENT_DARK = "#1f5fbf", "#184b98"

PENDING = "pending"
STATUS_STYLE = {
    preflight.OK: ("\u2713", "#1a7f37"),
    preflight.WARNING: ("!", "#8a5a00"),
    preflight.ERROR: ("\u2715", "#c0262d"),
    PENDING: ("\u2022", MUTED),
}
CHECK_DELAY_MS = 600
STEP_LINE = re.compile(r"^(\d+(?:\.\d+)*)\. ")
SIGNAL = "@@signal "  # sent every second by _worker
SILENCE_LIMIT = 30  # seconds without a signal before the window says so
# The pipeline prints each step when it ends. These are the slow ones that start after a given step.
SLOW_STEPS = {
    ("WoS", "1"): "Asking OpenAlex for the authors",
    ("WoS", "3"): "Asking OpenAlex for the cited references",
    ("Scopus", "1"): "Asking OpenAlex for the authors",
    ("Scopus", "2"): "Asking OpenAlex for the reference lists",
    ("Scopus", "3"): "Asking OpenAlex for the cited references",
}


def _default_data_file(name):
    path = os.path.join(DATA_DIR, name)
    return path if os.path.isfile(path) else ""


def _field_of(result):
    """Row of the window where a check result is shown."""
    name = result.name.split(":")[0]
    return {
        "Input files": "wos", "WoS": "wos", "Scopus": "scopus", "Scimago": "scimago",
        "Country": "country", "OpenAlex": "api_key",
    }.get(name, "output")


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


class App:
    def __init__(self, root):
        self.root = root
        self.events = queue.Queue()
        self.process = None
        self.stopped = False
        self.check_id = 0  # results of older checks are ignored
        self.check_timer = None
        self.results = []
        self.run_inputs = None
        self.started_at = None
        self.last_signal = None
        self.source = ""
        self.rows = {}

        self.vars = {
            "wos": tk.StringVar(),
            "scopus": tk.StringVar(),
            "scimago": tk.StringVar(value=_default_data_file("scimago.csv")),
            "country": tk.StringVar(value=_default_data_file("country.csv")),
            "api_key": tk.StringVar(value=os.getenv("OPENALEX_API_KEY", "")),
        }
        self._build()
        for var in self.vars.values():
            var.trace_add("write", self._inputs_changed)
        root.protocol("WM_DELETE_WINDOW", self._close)
        root.after(100, self._poll)
        self.check()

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
        style.configure("Title.TLabel", font=(FONT, 20, "bold"))
        style.configure("Subtitle.TLabel", foreground=MUTED)
        style.configure("Summary.TLabel", font=(FONT, 10, "bold"))
        style.configure("TEntry", fieldbackground=CARD, bordercolor=BORDER, lightcolor=CARD, padding=5)
        style.map("TEntry", bordercolor=[("focus", ACCENT)], lightcolor=[("focus", ACCENT)])
        style.configure("TButton", background=CARD, bordercolor=BORDER, lightcolor=CARD, darkcolor=CARD,
                        padding=(12, 5))
        style.map("TButton", background=[("disabled", BACKGROUND), ("active", "#e8edf4")],
                  foreground=[("disabled", "#8a94a1")])
        style.configure("Accent.TButton", background=ACCENT, foreground="white", bordercolor=ACCENT,
                        lightcolor=ACCENT, darkcolor=ACCENT, font=(FONT, 11, "bold"), padding=(24, 8))
        style.map("Accent.TButton",
                  background=[("disabled", "#c3cbd6"), ("active", ACCENT_DARK)],
                  bordercolor=[("disabled", "#c3cbd6")], lightcolor=[("disabled", "#c3cbd6")],
                  darkcolor=[("disabled", "#c3cbd6")], foreground=[("disabled", "#4f5a67")])
        style.configure("TCheckbutton", background=CARD)
        style.map("TCheckbutton", background=[("active", CARD)])
        style.configure("Horizontal.TProgressbar", background=ACCENT, troughcolor="#e3e8ef",
                        bordercolor="#e3e8ef", lightcolor=ACCENT, darkcolor=ACCENT)

    def _build(self):
        self._build_styles()
        self.root.title("BibFusion")
        self.root.configure(background=BACKGROUND)
        width = min(self._px(860), self.root.winfo_screenwidth())
        height = min(self._px(690), self.root.winfo_screenheight() - self._px(80))
        self.root.geometry(f"{width}x{height}")
        self.root.minsize(min(self._px(680), width), min(self._px(600), height))
        self.setup_page = self._build_setup_page()
        self.run_page = self._build_run_page()
        self._show(self.setup_page)

    def _show(self, page):
        for other in (self.setup_page, self.run_page):
            other.pack_forget()
        page.pack(fill="both", expand=True)

    def _page(self, title, subtitle):
        page = ttk.Frame(self.root, padding=(self._px(24), self._px(14)))
        title_label = ttk.Label(page, text=title, style="Title.TLabel")
        title_label.pack(anchor="w")
        subtitle_label = ttk.Label(page, text=subtitle, style="Subtitle.TLabel")
        subtitle_label.pack(anchor="w", pady=(0, self._px(10)))
        return page, title_label, subtitle_label

    def _card(self, page, title, hint):
        card = ttk.Frame(page, style="Card.TFrame", padding=(self._px(16), self._px(10)))
        card.pack(fill="x", pady=(0, self._px(10)))
        card.columnconfigure(1, weight=1)
        head = ttk.Frame(card, style="Inner.TFrame")
        head.grid(row=0, column=0, columnspan=3, sticky="w", pady=(0, self._px(4)))
        ttk.Label(head, text=title, style="Section.TLabel").pack(side="left")
        ttk.Label(head, text=hint, style="Muted.TLabel").pack(side="left", padx=self._px(10))
        return card

    def _row(self, card, index, field, label, button=None):
        """One input: label, entry, optional widget on the right, and its status below."""
        row = index * 2 + 1
        ttk.Label(card, text=label, style="Field.TLabel", width=16).grid(row=row, column=0, sticky="w")
        entry = ttk.Entry(card, textvariable=self.vars[field], show="\u2022" if field == "api_key" else "")
        entry.grid(row=row, column=1, sticky="ew")
        if button:
            button.grid(row=row, column=2, padx=(self._px(8), 0))
        status = ttk.Label(card, style="Muted.TLabel")
        status.grid(row=row + 1, column=1, columnspan=2, sticky="ew", pady=(1, self._px(5)))
        status.bind("<Configure>", lambda e: status.configure(wraplength=e.width))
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
        page, _, _ = self._page("BibFusion", "Merge and enrich your Web of Science and Scopus exports.")

        card = self._card(page, "1. Your exports", "Select at least one. WoS accepts several files.")
        self._row(card, 0, "wos", "WoS (.txt)", self._browse_button(card, "wos", ".txt"))
        self._row(card, 1, "scopus", "Scopus (.csv)", self._browse_button(card, "scopus", ".csv"))

        card = self._card(page, "2. Reference files", "Both are required.")
        self._row(card, 0, "scimago", "Scimago (.csv)", self._browse_button(card, "scimago", ".csv"))
        self._row(card, 1, "country", "Country (.csv)", self._browse_button(card, "country", ".csv"))

        card = self._card(page, "3. OpenAlex", "Adds authors, ORCID and references. The key is not saved.")
        show = tk.BooleanVar()
        toggle = ttk.Checkbutton(card, text="Show", variable=show)
        key = self._row(card, 0, "api_key", "API key", toggle)
        toggle.configure(command=lambda: key.configure(show="" if show.get() else "\u2022"))

        footer = ttk.Frame(page)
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
        page, self.run_title, self.run_step = self._page("Running", "")
        self.progress = ttk.Progressbar(page, mode="indeterminate")
        self.progress.pack(fill="x")
        self.activity = ttk.Label(page, style="Summary.TLabel")
        self.activity.pack(anchor="w", pady=(self._px(8), 0))
        self.elapsed = ttk.Label(page, style="Subtitle.TLabel")
        self.elapsed.pack(anchor="w", pady=(0, self._px(8)))

        # Packed before the log so that a small window never hides the buttons
        footer = ttk.Frame(page)
        footer.pack(side="bottom", fill="x", pady=(self._px(12), 0))
        self.back_button = ttk.Button(footer, text="Back to files", command=self._back)
        self.back_button.pack(side="left")
        self.stop_button = ttk.Button(footer, text="Stop", command=self.stop)
        self.stop_button.pack(side="right")
        self.open_button = ttk.Button(
            footer, text="Open results", style="Accent.TButton", command=self._open_results
        )

        box = ttk.Frame(page, style="Card.TFrame", padding=1)
        box.pack(fill="both", expand=True)
        scroll = ttk.Scrollbar(box)
        scroll.pack(side="right", fill="y")
        self.log = tk.Text(box, wrap="word", state="disabled", relief="flat", background=CARD, foreground=TEXT,
                           font=("Consolas" if sys.platform == "win32" else "Courier", 9),
                           padx=self._px(10), pady=self._px(8), height=5, yscrollcommand=scroll.set)
        self.log.pack(side="left", fill="both", expand=True)
        scroll.configure(command=self.log.yview)
        return page

    def _log(self, text):
        at_end = self.log.yview()[1] >= 0.999  # do not move the text while the user reads above
        self.log.configure(state="normal")
        self.log.insert("end", text)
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
            "api_key": values["api_key"].strip(),
        }

    def _inputs_changed(self, *_):
        self.check_id += 1
        self.start_button.configure(state="disabled")
        self.summary.configure(text="Checking\u2026", foreground=MUTED)
        if self.check_timer:
            self.root.after_cancel(self.check_timer)
        # Wait for a pause in the typing
        self.check_timer = self.root.after(CHECK_DELAY_MS, self.check)

    # ---------- checks ----------

    def check(self, then_start=False):
        if self.check_timer:
            self.root.after_cancel(self.check_timer)
            self.check_timer = None
        self.check_id += 1
        check_id = self.check_id
        inputs = self._read_inputs()
        self.results = []
        self.start_button.configure(state="disabled")
        self.summary.configure(text="Checking\u2026", foreground=MUTED)
        for field in self.rows:
            self._set_status(field, PENDING, "Checking\u2026")

        def work():
            try:
                for result in preflight.iter_checks(**inputs):
                    if check_id != self.check_id:
                        return
                    self.events.put(("check", (check_id, result)))
            except Exception as e:
                result = preflight.CheckResult("Checks", preflight.ERROR, f"Unexpected error: {e}")
                self.events.put(("check", (check_id, result)))
            self.events.put(("checked", (check_id, inputs, then_start)))

        threading.Thread(target=work, daemon=True).start()

    def _set_status(self, field, status, message):
        icon, color = STATUS_STYLE[status]
        self.rows[field].configure(text=f"{icon}  {message}", foreground=color)

    def _on_check(self, check_id, result):
        if check_id != self.check_id:
            return
        self.results.append(result)
        field = _field_of(result)
        if result.name == "Input files":
            self._set_status("wos", PENDING, "Not selected")
        elif field in self.rows:
            self._set_status(field, *_summarize([r for r in self.results if _field_of(r) == field]))

    def _on_checked(self, check_id, inputs, then_start):
        if check_id != self.check_id:
            return
        if not inputs["wos_paths"]:
            self._set_status("wos", PENDING, "Not selected")
        if not inputs["scopus_path"]:
            self._set_status("scopus", PENDING, "Not selected")

        if preflight.has_errors(self.results):
            self._show_missing()
            return
        self.start_button.configure(state="normal")
        output = [r for r in self.results if _field_of(r) == "output" and r.status == preflight.WARNING]
        text = "Ready to start." + "".join(f" {r.message}" for r in output)
        self.summary.configure(text=text, foreground=STATUS_STYLE[preflight.OK][1])
        if then_start:
            self._run(inputs)

    def _show_missing(self):
        """Say in one line what stops the start; the detail is next to each file."""
        errors = [r for r in self.results if r.status == preflight.ERROR]
        if errors[0].name == "Input files":
            text = "To start, select a WoS or Scopus file."
            color = MUTED
        elif _field_of(errors[0]) == "output":
            text, color = errors[0].message, STATUS_STYLE[preflight.ERROR][1]
        else:
            names = dict.fromkeys(r.name.split(":")[0] for r in errors if _field_of(r) != "output")
            text, color = f"Before starting, fix: {', '.join(names)}.", STATUS_STYLE[preflight.ERROR][1]
        self.summary.configure(text=text, foreground=color)

    # ---------- run ----------

    def start(self):
        # Check again: a file may have been moved or opened in Excel since the last check
        self.check(then_start=True)

    def _run(self, inputs):
        warnings = [r for r in self.results if r.status == preflight.WARNING]
        if warnings:
            text = "\n\n".join(f"{w.name}: {w.message}" for w in warnings)
            if not messagebox.askyesno("BibFusion", f"{text}\n\nStart anyway?", parent=self.root):
                return
        arguments = {
            "path_wos": inputs["wos_paths"] or None,
            "path_scopus": inputs["scopus_path"] or None,
            "path_scimago": inputs["scimago_path"],
            "path_country": inputs["country_path"],
            "API_KEY_OPENALEX": inputs["api_key"] or None,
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

        self.run_inputs = inputs
        self.stopped = False
        self.started_at = self.last_signal = time.monotonic()
        self.requests_sent = 0
        self.source = ""
        self.log.configure(state="normal")
        self.log.delete("1.0", "end")
        self.log.configure(state="disabled")
        self.run_title.configure(text="Running", foreground=TEXT)
        self.run_step.configure(text="Starting\u2026")
        self.open_button.pack_forget()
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
        self.events.put(("finished", process.wait()))

    def _on_signal(self, requests_sent):
        self.last_signal = time.monotonic()
        self.requests_sent = requests_sent

    def _on_log(self, line):
        self._log(line)
        text = line.strip()
        step = STEP_LINE.match(text)
        if text.startswith("Reading "):
            self.source = text.split()[1]
            self.run_step.configure(text=text)
        elif step:
            now = SLOW_STEPS.get((self.source, step.group(1)))
            if now:
                self.run_step.configure(text=f"{self.source}: {now}. This is one of the longest steps.")
            else:
                self.run_step.configure(text=f"{self.source}: step completed: {text}")

    def _on_finished(self, code):
        self.process = None
        self.progress.configure(mode="determinate", value=0 if code or self.stopped else 100)
        self.activity.configure(text="")
        self.elapsed.configure(text=f"Total time: {self._elapsed_time()}")
        self.stop_button.pack_forget()
        self.back_button.configure(state="normal")
        if self.stopped:
            title, status, text = "Stopped", preflight.WARNING, "The results are incomplete."
        elif code:
            title, status, text = "Failed", preflight.ERROR, "The last lines below show the error."
        else:
            title, status, text = "Finished", preflight.OK, "Your tables are ready."
            self.open_button.pack(side="right")
            self._log("\nResults:\n" + "\n".join(self._result_dirs()) + "\n")
        self.run_title.configure(text=title, foreground=STATUS_STYLE[status][1])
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
        if self.process and messagebox.askyesno("BibFusion", "Stop the process?", parent=self.root):
            if self.process:  # it may have ended while the question was open
                self.stopped = True
                self.process.terminate()

    def _close(self):
        if self.process:
            if not messagebox.askyesno("BibFusion", "The process is running. Stop it and close?", parent=self.root):
                return
            if self.process:
                self.process.terminate()
        self.root.destroy()

    # ---------- events from the worker threads ----------

    def _poll(self):
        # Reschedule first: a message box below blocks this call but must not stop the loop
        self.root.after(100, self._poll)
        handlers = {
            "check": lambda data: self._on_check(*data),
            "checked": lambda data: self._on_checked(*data),
            "log": self._on_log,
            "signal": self._on_signal,
            "finished": self._on_finished,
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
