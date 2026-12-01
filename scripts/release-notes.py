"""Print the CHANGELOG.md section for a release tag, or for the current crate."""

import argparse
import re
import tomllib
from pathlib import Path


def release_notes(changelog: str, version: str) -> str:
    sections = re.split(r"^##[ \t]+([^\n]+)$", changelog, flags=re.MULTILINE)
    entries = [
        body.strip("\n")
        for heading, body in zip(sections[1::2], sections[2::2], strict=True)
        if heading.strip() == version
    ]
    if len(entries) != 1 or not entries[0].strip():
        raise ValueError(f"CHANGELOG.md needs exactly one nonempty '## {version}' section")
    return entries[0]


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("tag", nargs="?", help="release tag, e.g. v0.3.0")
    args = parser.parse_args()
    if args.tag:
        version = args.tag.removeprefix("v")
    else:
        with Path("Cargo.toml").open("rb") as manifest:
            version = tomllib.load(manifest)["package"]["version"]
    try:
        print(release_notes(Path("CHANGELOG.md").read_text(encoding="utf-8"), version))
    except ValueError as error:
        parser.exit(1, f"{error}\n")


if __name__ == "__main__":
    main()
