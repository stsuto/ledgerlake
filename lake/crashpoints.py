"""Named places where a test can stop the process, to show what a crash there leaves behind.

A crash test needs the process to die at one exact step, every time. The environment variable
LEDGERLAKE_CRASH_POINT names the step; without it, `crash_point` does nothing.
"""

from __future__ import annotations

import os
import sys

VARIABLE = "LEDGERLAKE_CRASH_POINT"
# Not a code that Python or Docker uses for anything else, so a test can tell this crash from an
# ordinary failure.
EXIT_CODE = 86


def crash_point(name: str) -> None:
    if os.environ.get(VARIABLE) == name:
        print(f"crash point {name}: stopping the process", file=sys.stderr, flush=True)
        # os._exit, like a kill, runs no `finally` block, no `with` exit and no atexit handler.
        os._exit(EXIT_CODE)
