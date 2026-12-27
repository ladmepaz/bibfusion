"""Desktop window that checks every input file before it runs the BibFusion pipeline."""

import json
import os
import queue
import subprocess
import sys
import threading
import tkinter as tk
from tkinter import filedialog, messagebox, ttk
from tkinter.scrolledtext import ScrolledText

from . import preflight

SRC_DIR = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
DATA_DIR = os.path.join(os.path.dirname(SRC_DIR), "data")

STATUS_STYLE = {
    preflight.OK: ("OK", "#1a7f37"),
    preflight.WARNING: ("Warning", "#9a6700"),
    preflight.ERROR: ("Error", "#cf222e"),
}


def _default_data_file(name):
    path = os.path.join(DATA_DIR, name)
    return path if os.path.isfile(path) else ""


class App:
    def __init__(self, root):
        self.root = root
        self.events = queue.Queue()
        self.process = None
        self.stopped = False
        self.checked_inputs = None
        self.warnings = []

        self.wos = tk.StringVar()
        self.scopus = tk.StringVar()
        self.scimago = tk.StringVar(value=_default_data_file("scimago.csv"))
        self.country = tk.StringVar(value=_default_data_file("country.csv"))
        self.api_key = tk.StringVar(value=os.getenv("OPENALEX_API_KEY", ""))

        self._build()
        for var in (self.wos, self.scopus, self.scimago, self.country, self.api_key):
            var.trace_add("write", self._inputs_changed)
        root.protocol("WM_DELETE_WINDOW", self._close)
        root.after(100, self._poll)

    # ---------- layout ----------

    def _build(self):
        self.root.title("BibFusion")
        self.root.geometry("900x680")
        self.root.minsize(720, 560)
        main = ttk.Frame(self.root, padding=12)
        main.pack(fill="both", expand=True)
        main.columnconfigure(0, weight=1)
        main.rowconfigure(3, weight=1)

        form = ttk.LabelFrame(main, text="1. Files", padding=8)
        form.grid(row=0, column=0, sticky="ew")
        form.columnconfigure(1, weight=1)
        self.inputs = []
        self._file_row(form, 0, "WoS (.txt, one or more)", self.wos, ".txt", multiple=True)
        self._file_row(form, 1, "Scopus (.csv)", self.scopus, ".csv")
        self._file_row(form, 2, "Scimago (.csv)", self.scimago, ".csv")
        self._file_row(form, 3, "Country (.csv)", self.country, ".csv")
        ttk.Label(form, text="OpenAlex API key").grid(row=4, column=0, sticky="w", pady=3)
        key = ttk.Entry(form, textvariable=self.api_key, show="*")
        key.grid(row=4, column=1, columnspan=2, sticky="ew", padx=(8, 0))
        self.inputs.append(key)

        checks = ttk.LabelFrame(main, text="2. Checks", padding=8)
        checks.grid(row=1, column=0, sticky="ew", pady=(10, 0))
        self.checks = ScrolledText(checks, height=10, wrap="word", state="disabled", font="TkDefaultFont")
        self.checks.pack(fill="both", expand=True)
        self.checks.tag_configure("name", font="TkHeadingFont")
        for status, (_, color) in STATUS_STYLE.items():
            self.checks.tag_configure(status, foreground=color, font="TkHeadingFont")

        buttons = ttk.Frame(main)
        buttons.grid(row=2, column=0, sticky="ew", pady=10)
        self.check_button = ttk.Button(buttons, text="Check files", command=self.check)
        self.check_button.pack(side="left")
        self.start_button = ttk.Button(buttons, text="Start", command=self.start, state="disabled")
        self.start_button.pack(side="left", padx=8)
        self.stop_button = ttk.Button(buttons, text="Stop", command=self.stop, state="disabled")
        self.stop_button.pack(side="left")
        self.status = ttk.Label(buttons, text="Select the files and press 'Check files'.")
        self.status.pack(side="left", padx=12)

        log = ttk.LabelFrame(main, text="3. Progress", padding=8)
        log.grid(row=3, column=0, sticky="nsew")
        self.log = ScrolledText(log, height=8, wrap="word", state="disabled")
        self.log.pack(fill="both", expand=True)

    def _file_row(self, parent, row, label, var, extension, multiple=False):
        def browse():
            options = {"parent": self.root, "filetypes": [(f"{extension} files", f"*{extension}")]}
            if multiple:
                chosen = ";".join(filedialog.askopenfilenames(**options))
            else:
                chosen = filedialog.askopenfilename(**options)
            if chosen:
                var.set(chosen)

        ttk.Label(parent, text=label).grid(row=row, column=0, sticky="w", pady=3)
        entry = ttk.Entry(parent, textvariable=var)
        entry.grid(row=row, column=1, sticky="ew", padx=8)
        button = ttk.Button(parent, text="Browse...", command=browse)
        button.grid(row=row, column=2)
        self.inputs += [entry, button]

    def _append(self, widget, *chunks):
        widget.configure(state="normal")
        for text, tag in chunks:
            widget.insert("end", text, tag)
        widget.see("end")
        widget.configure(state="disabled")

    def _clear(self, widget):
        widget.configure(state="normal")
        widget.delete("1.0", "end")
        widget.configure(state="disabled")

    def _set_busy(self, busy):
        state = "disabled" if busy else "normal"
        for widget in self.inputs:
            widget.configure(state=state)
        self.check_button.configure(state=state)
        self.start_button.configure(state="disabled")

    # ---------- inputs ----------

    def _read_inputs(self):
        def clean(text):
            # "Copy as path" in Windows adds quotes
            text = text.strip().strip('"').strip()
            return os.path.abspath(text) if text else ""

        return {
            "wos_paths": [p for p in map(clean, self.wos.get().split(";")) if p],
            "scopus_path": clean(self.scopus.get()),
            "scimago_path": clean(self.scimago.get()),
            "country_path": clean(self.country.get()),
            "api_key": self.api_key.get().strip(),
        }

    def _inputs_changed(self, *_):
        self.checked_inputs = None
        self.start_button.configure(state="disabled")
        self.status.configure(text="Press 'Check files' before starting.")

    # ---------- checks ----------

    def check(self, then_start=False):
        inputs = self._read_inputs()
        self._clear(self.checks)
        self._set_busy(True)
        self.status.configure(text="Checking files...")

        def work():
            results = []
            try:
                for result in preflight.iter_checks(**inputs):
                    results.append(result)
                    self.events.put(("check", result))
            except Exception as e:
                result = preflight.CheckResult("Checks", preflight.ERROR, f"Unexpected error: {e}")
                results.append(result)
                self.events.put(("check", result))
            self.events.put(("checked", (inputs, results, then_start)))

        threading.Thread(target=work, daemon=True).start()

    def _on_checked(self, inputs, results, then_start):
        self._set_busy(False)
        if preflight.has_errors(results):
            self.checked_inputs = None
            self.status.configure(text="Fix the errors and check again.")
            return
        self.checked_inputs = inputs
        self.warnings = [r for r in results if r.status == preflight.WARNING]
        self.start_button.configure(state="normal")
        self.status.configure(text="Everything needed is in place.")
        if then_start:
            self._run()

    # ---------- run ----------

    def start(self):
        # Check again: a file may have been moved or opened in Excel since the last check
        self.check(then_start=True)

    def _run(self):
        if self.warnings:
            text = "\n\n".join(f"{w.name}: {w.message}" for w in self.warnings)
            if not messagebox.askyesno("BibFusion", f"{text}\n\nStart anyway?", parent=self.root):
                return
        inputs = self.checked_inputs
        arguments = {
            "path_wos": inputs["wos_paths"] or None,
            "path_scopus": inputs["scopus_path"] or None,
            "path_scimago": inputs["scimago_path"],
            "path_country": inputs["country_path"],
            "API_KEY_OPENALEX": inputs["api_key"] or None,
        }
        env = dict(os.environ, PYTHONIOENCODING="utf-8", PYTHONUNBUFFERED="1")
        env["PYTHONPATH"] = os.pathsep.join(filter(None, [SRC_DIR, env.get("PYTHONPATH")]))

        self._clear(self.log)
        self.stopped = False
        try:
            self.process = subprocess.Popen(
                [sys.executable, "-m", "bibfusion._worker"],
                stdin=subprocess.PIPE, stdout=subprocess.PIPE, stderr=subprocess.STDOUT,
                encoding="utf-8", errors="replace", env=env,
                creationflags=getattr(subprocess, "CREATE_NO_WINDOW", 0),
            )
        except OSError as e:
            messagebox.showerror("BibFusion", f"The process could not start: {e}", parent=self.root)
            return
        self._set_busy(True)
        self.stop_button.configure(state="normal")
        self.status.configure(text="Running. Large files can take hours.")
        threading.Thread(target=self._follow, args=(self.process, arguments), daemon=True).start()

    def _follow(self, process, arguments):
        # The key goes through stdin, so it never shows in the process list
        try:
            with process.stdin as stdin:
                json.dump(arguments, stdin)
        except OSError:
            pass  # the child already ended; its output says why
        key = arguments["API_KEY_OPENALEX"]
        for line in process.stdout:
            # Some error messages include the request URL, which carries the key
            self.events.put(("log", line.replace(key, "***") if key else line))
        self.events.put(("finished", process.wait()))

    def _on_finished(self, code):
        self.process = None
        self._set_busy(False)
        self.stop_button.configure(state="disabled")
        self.start_button.configure(state="normal" if self.checked_inputs else "disabled")
        if self.stopped:
            self.status.configure(text="Stopped. The results are incomplete.")
        elif code:
            self.status.configure(text="Failed. The last lines below show the error.")
            messagebox.showerror("BibFusion", "The process failed. See the last lines of Progress.", parent=self.root)
        else:
            inputs = self.checked_inputs
            folders = preflight.output_dirs(inputs["wos_paths"], inputs["scopus_path"])
            self._append(self.log, ("\nResults:\n" + "\n".join(folders) + "\n", ()))
            self.status.configure(text="Finished.")
            messagebox.showinfo("BibFusion", "Finished. The results folders are listed in Progress.", parent=self.root)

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
        for _ in range(500):
            try:
                kind, data = self.events.get_nowait()
            except queue.Empty:
                return
            if kind == "check":
                label, _color = STATUS_STYLE[data.status]
                self._append(
                    self.checks, (f"{label}  ", data.status), (data.name, "name"), (f"  {data.message}\n", ())
                )
            elif kind == "checked":
                self._on_checked(*data)
            elif kind == "log":
                self._append(self.log, (data, ()))
            elif kind == "finished":
                self._on_finished(data)


def main():
    root = tk.Tk()
    App(root)
    root.mainloop()


if __name__ == "__main__":
    main()
