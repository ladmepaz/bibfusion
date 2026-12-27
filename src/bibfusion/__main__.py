"""Open the BibFusion window. The paths and the OpenAlex key are entered there, never in this file."""

import os
import runpy

if __package__:
    from .gui import main
else:
    # Opened as a plain file, for example with the Run button of VS Code
    def main():
        root = os.path.abspath(os.path.join(os.path.dirname(__file__), "..", ".."))
        runpy.run_path(os.path.join(root, "run_bibfusion.py"), run_name="__main__")


if __name__ == "__main__":
    main()
