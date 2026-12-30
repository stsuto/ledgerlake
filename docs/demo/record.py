# /// script
# requires-python = "==3.13.*"
# dependencies = ["pillow==13.0.0"]
# ///
"""Make docs/demo/demo.gif from a real run of the demo. From the root of the repository:

    uv run docs/demo/record.py record                 plays the demo, and writes docs/demo/demo.txt
    uv run docs/demo/record.py render --font <a monospaced .ttf file>

`demo.txt` has every line the demo printed, with the second at which it came. The GIF shows the
scenarios in SHOWN and nothing else, line by line. Only waiting times are changed, by `pause`.

Not part of the project's own code or its dependencies: uv installs Pillow for this script alone.
"""

import argparse
import io
import os
import subprocess
import sys
import time
from pathlib import Path

from PIL import Image, ImageColor, ImageDraw, ImageFont

FOLDER = Path(__file__).resolve().parent
TEXT, GIF = FOLDER / "demo.txt", FOLDER / "demo.gif"
SHOWN = ("Scenario 3", "Scenario 5")
COLUMNS, ROWS, FONT_SIZE = 122, 34, 14
BACKGROUND, PLAIN = "#0d1117", "#c9d1d9"
HEADING, COMMAND, GOOD, BAD = "#e3b341", "#79c0ff", "#56d364", "#ff7b72"


def record() -> None:
    if isinstance(sys.stdout, io.TextIOWrapper):
        sys.stdout.reconfigure(encoding="utf-8")  # for the borders of the tables, on Windows
    started = time.monotonic()
    # Of this script's own environment. uv would warn about it in the first line of the recording.
    environment = {name: value for name, value in os.environ.items() if name != "VIRTUAL_ENV"}
    command = ["uv", "run", "ledgerlake", "dev", "demo"]
    with (
        subprocess.Popen(
            command,
            cwd=FOLDER.parent.parent,
            env=environment,
            stdout=subprocess.PIPE,
            stderr=subprocess.STDOUT,
            encoding="utf-8",
        ) as process,
        TEXT.open("w", encoding="utf-8", newline="\n") as file,
    ):
        assert process.stdout is not None
        for line in process.stdout:
            print(line, end="", flush=True)
            file.write(f"{time.monotonic() - started:7.2f} {line}")
    if process.returncode != 0:
        raise SystemExit("the demo failed, so there is nothing to show")


def shown_lines() -> list[tuple[float, str]]:
    lines = []
    show = False
    for line in TEXT.read_text(encoding="utf-8").splitlines():
        at, text = float(line[:7]), line[8:]
        if text.startswith("=== "):
            show = text.startswith(tuple(f"=== {name}" for name in SHOWN))
        elif text.startswith("All five scenarios"):
            show = True
        if show:
            lines.append((at, text))
    return lines


def pause(seconds: float, text: str) -> int:
    """Milliseconds until the next line. A long wait is cut to one second, and a line that came at
    once stays long enough to be seen. The reader gets time at the end of a table and at a verdict."""
    reading = 2200 if text.startswith("└") else 600 if text.startswith(("  ok:", ">", "===")) else 60
    return max(reading, min(1000, round(seconds * 1000)))


def color(text: str) -> str:
    if text.startswith("=== "):
        return HEADING
    if text.startswith("> "):
        return COMMAND
    if text.startswith(("  ok:", "All five")):
        return GOOD
    if ": blocked" in text or text.startswith("  failed checks"):
        return BAD
    return PLAIN


def one_palette() -> Image.Image:
    """The same colors for every frame: each text color in 16 steps from the background, for the
    edges of the letters. A palette chosen for each frame would drop a color that is rare in it."""
    dark = ImageColor.getrgb(BACKGROUND)
    values = []
    for name in (PLAIN, HEADING, COMMAND, GOOD, BAD):
        bright = ImageColor.getrgb(name)
        for step in range(16):
            values += [d + (b - d) * step // 15 for d, b in zip(dark, bright, strict=True)]
    palette = Image.new("P", (1, 1))
    palette.putpalette(values)
    return palette


def render(font_file: Path) -> None:
    font = ImageFont.truetype(str(font_file), FONT_SIZE)
    _, top, _, bottom = font.getbbox("█")
    width, height = round(font.getlength("M")), round(bottom - top)
    palette = one_palette()
    size = (COLUMNS * width + 20, ROWS * height + 20)
    screen: list[tuple[str, str]] = []
    frames, times = [], []
    lines = shown_lines()
    for number, (at, text) in enumerate(lines):
        pieces = [text[start : start + COLUMNS] for start in range(0, max(len(text), 1), COLUMNS)]
        screen = (screen + [(piece, color(text)) for piece in pieces])[-ROWS:]
        image = Image.new("RGB", size, BACKGROUND)
        draw = ImageDraw.Draw(image)
        for row, (piece, fill) in enumerate(screen):
            draw.text((10, 10 + row * height), piece, font=font, fill=fill)
        frames.append(image.quantize(palette=palette, dither=Image.Dither.NONE))
        following = lines[number + 1][0] if number + 1 < len(lines) else at + 5
        times.append(5000 if number + 1 == len(lines) else pause(following - at, text))
    frames[0].save(GIF, save_all=True, append_images=frames[1:], duration=times, loop=0, optimize=True)
    print(f"{GIF}: {len(frames)} frames, {sum(times) / 1000:.0f} s, {GIF.stat().st_size / 1e6:.1f} MB")


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("step", choices=("record", "render"))
    parser.add_argument("--font", type=Path)
    args = parser.parse_args()
    if args.step == "record":
        record()
    elif args.font:
        render(args.font)
    else:
        parser.error("render needs --font")
