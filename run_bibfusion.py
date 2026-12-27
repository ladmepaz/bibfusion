"""Open the BibFusion window with the project's virtual environment, without activating it.

Use it from VS Code (F5 or Run), or double-click BibFusion.bat on Windows.
"""

import os
import subprocess
import sys

ROOT = os.path.dirname(os.path.abspath(__file__))
WINDOWS = sys.platform == "win32"


def find_pythons():
    """Python of each virtual environment in this folder, whatever its name, then the current one."""
    pythons = []
    for entry in sorted(os.scandir(ROOT), key=lambda e: e.name):
        python = os.path.join(entry.path, *(("Scripts", "python.exe") if WINDOWS else ("bin", "python")))
        if os.path.isfile(os.path.join(entry.path, "pyvenv.cfg")) and os.path.isfile(python):
            pythons.append(python)
    return pythons + [sys.executable]


def import_error(python, env):
    """Last line of the error if this Python cannot run BibFusion, or None if it can."""
    try:
        result = subprocess.run(
            [python, "-c", "import tkinter, bibfusion"], env=env, cwd=ROOT, capture_output=True, text=True
        )
    except OSError as e:
        return str(e)
    if result.returncode == 0:
        return None
    return (result.stderr.strip().splitlines() or ["unknown error"])[-1]


def main():
    env = dict(os.environ)
    env["PYTHONPATH"] = os.pathsep.join(filter(None, [os.path.join(ROOT, "src"), env.get("PYTHONPATH")]))

    pythons = find_pythons()
    problems = []
    for python in pythons:
        problem = import_error(python, env)
        if problem is None:
            break
        problems.append(f"  {python}\n    {problem}")
    else:
        call = "& " if WINDOWS else ""
        print("BibFusion cannot start. Tried:\n" + "\n".join(problems))
        if len(pythons) == 1:
            print(f'\nThere is no virtual environment in this folder. Create it:\n  {call}"{sys.executable}" -m venv '
                  f'"{os.path.join(ROOT, ".venv")}"\nand open BibFusion again to see the next step.')
        else:
            print(f'\nInstall the requirements:\n  {call}"{pythons[0]}" -m pip install -r '
                  f'"{os.path.join(ROOT, "requirements.txt")}"')
        return 1

    if "--detach" in sys.argv:
        windowless = os.path.join(os.path.dirname(python), "pythonw.exe")
        subprocess.Popen([windowless if os.path.isfile(windowless) else python, "-m", "bibfusion"], env=env, cwd=ROOT)
        return 0
    return subprocess.call([python, "-m", "bibfusion"], env=env, cwd=ROOT)


if __name__ == "__main__":
    sys.exit(main())
