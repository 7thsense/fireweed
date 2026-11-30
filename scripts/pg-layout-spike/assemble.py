#!/usr/bin/env python3
"""Replace @@RESULTS@@ in the spike report with summarize.py's tables.

    python3 assemble.py REPORT.md DIR_1024 DIR_4096
"""
import subprocess
import sys
from pathlib import Path

report, d1, d4 = sys.argv[1:4]
here = Path(__file__).parent


def section(d, n):
    out = subprocess.run([sys.executable, str(here / "summarize.py"), d, n], capture_output=True, text=True,
                         check=True).stdout
    lines = []
    for line in out.splitlines():
        if line.startswith("#"):
            line = "#" + line  # nest under "## Results"
        lines.append(line.replace(f"## {n} spaces", f"## {int(n):,} spaces"))
    return "\n".join(lines).strip()


text = Path(report).read_text()
body = section(d1, "1024") + "\n\n" + section(d4, "4096")
Path(report).write_text(text.replace("@@RESULTS@@", body))
