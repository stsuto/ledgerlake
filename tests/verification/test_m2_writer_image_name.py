"""Milestone 2, second pass: the bronze writer's image is named after what it is built from.

`dev up` builds the image only if no image with that name exists yet, so that a second `dev up`
leaves a healthy writer alone. That is safe only while the name changes with every file that goes
into the image. A file that the Dockerfile copies but the name leaves out would be worse than the
restart it replaced: after a change to it, `dev up` would keep the old writer running, without any
error.

The tests work on a copy of the checkout and ask Compose for the image name, as `lake.stack` makes
it resolve. They need the `docker` command, but no stack and no build.
"""

from __future__ import annotations

import shutil
from pathlib import Path

import pytest

from lake import stack
from lake.settings import ENV_EXAMPLE, REPO_ROOT, load_stack_settings

DOCKERFILE = "infra/bronze-writer/Dockerfile"
# Large, or not part of a checkout. None of it reaches the image: .dockerignore lets through only
# what the Dockerfile copies.
NOT_COPIED = shutil.ignore_patterns(
    ".git", ".venv", ".data", ".worktrees", "worktrees", "__pycache__", ".*_cache", ".hypothesis"
)


@pytest.fixture
def checkout(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Path:
    """A copy of this checkout that `lake.stack` takes for the repository."""
    copy = Path(shutil.copytree(REPO_ROOT, tmp_path / "checkout", ignore=NOT_COPIED))
    monkeypatch.setattr(stack, "REPO_ROOT", copy)
    return copy


def image_name() -> str:
    images = stack.compose(load_stack_settings(ENV_EXAMPLE), "--profile", "capture", "config", "--images")
    [name] = [line for line in images.split() if "bronze-writer" in line]
    return name


def copied_by_the_dockerfile(checkout: Path) -> list[str]:
    """The sources of every COPY line: all but the options and the last word, the destination."""
    sources: list[str] = []
    for line in (checkout / DOCKERFILE).read_text(encoding="utf-8").splitlines():
        words = line.split()
        if words and words[0] == "COPY":
            sources += [word for word in words[1:-1] if not word.startswith("--")]
    return sources


def change(path: Path) -> None:
    with path.open("ab") as file:
        file.write(b"\n# changed by the verifier's test\n")


def test_the_image_name_is_the_same_for_the_same_files(checkout: Path) -> None:
    assert image_name() == image_name()


def test_the_image_name_changes_with_every_file_the_dockerfile_copies(checkout: Path) -> None:
    sources = copied_by_the_dockerfile(checkout)
    assert {"lake", "source", "uv.lock"} <= set(sources), sources
    seen = {image_name()}
    for source in sources:
        path = checkout / source
        # For a folder, one file somewhere inside it.
        files = sorted(file for file in path.rglob("*") if file.is_file()) if path.is_dir() else [path]
        change(files[-1])
        name = image_name()
        assert name not in seen, f"a change in {source} ({files[-1].name}) leaves the image name as it was"
        seen.add(name)


def test_the_image_name_changes_with_the_dockerfile(checkout: Path) -> None:
    before = image_name()
    change(checkout / DOCKERFILE)
    assert image_name() != before


def test_a_new_file_in_a_copied_folder_changes_the_image_name(checkout: Path) -> None:
    before = image_name()
    (checkout / "lake" / "bronze" / "new_module.py").write_text("NEW = 1\n", encoding="utf-8")
    assert image_name() != before


def test_what_does_not_go_into_the_image_leaves_its_name_alone(checkout: Path) -> None:
    """Otherwise an edited test or a compiled file would replace a writer that runs well."""
    before = image_name()
    change(checkout / "tests" / "conftest.py")
    change(checkout / "SPEC.md")
    compiled = checkout / "lake" / "__pycache__"
    compiled.mkdir(exist_ok=True)
    (compiled / "stack.cpython-313.pyc").write_bytes(b"compiled")
    assert image_name() == before
