#!/usr/bin/env python3
"""Collects the license texts of all third party crates in the release binaries.

Usage: collect-licenses.py <output file> <target triple> [cargo feature args...]

Pass the same target and feature arguments as to `cargo build`. The texts are
copied verbatim from the sources of the exact crate versions in Cargo.lock,
including those of vendored code (e.g. jemalloc in tikv-jemalloc-sys).

Fails if there is no license text for a crate. In that case:
  - add the text from the crate's repository to .github/licenses and map the
    crate to it in FALLBACKS below
  - crates that are available under Apache-2.0 need no entry, that license has
    no crate specific parts, so the standard text is used
"""

import json
import os
import re
import subprocess
import sys

TEXTS = os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "licenses")

# crates that are published without their license file -> file in TEXTS
FALLBACKS = {
    "ratatui-termina": "ratatui.txt",
    "tonic-prost": "grpc-rust.txt",
    "vtparse": "wezterm.txt",
    "wezterm-input-types": "wezterm.txt",
}

# workspace members that are not part of the release zips
NOT_SHIPPED = {"worterbuch-test"}

LICENSE_FILE = re.compile(r"(licen[sc]e|unlicense|copying|copyright|notice)", re.I)
SOURCE_FILE = re.compile(r"\.(rs|c|h|cc|cpp|py|js|sh|toml|json|ya?ml)$", re.I)


def shipped_crates(metadata):
    """Third party packages reachable through normal (non build/dev) deps."""
    packages = {p["id"]: p for p in metadata["packages"]}
    nodes = {n["id"]: n for n in metadata["resolve"]["nodes"]}
    members = set(metadata["workspace_members"])
    todo = [m for m in members if packages[m]["name"] not in NOT_SHIPPED]
    seen = set()
    while todo:
        current = todo.pop()
        if current in seen:
            continue
        seen.add(current)
        for dep in nodes[current]["deps"]:
            if any(kind["kind"] is None for kind in dep["dep_kinds"]):
                todo.append(dep["pkg"])
    return sorted(
        (packages[i] for i in seen - members), key=lambda p: (p["name"], p["version"])
    )


def read(path):
    with open(path, encoding="utf-8", errors="replace") as f:
        return f.read().strip("\n")


def license_texts(package):
    """List of (file name, text), empty if there is no license text."""
    root = os.path.dirname(package["manifest_path"])
    paths = set()
    if package["license_file"]:
        paths.add(os.path.normpath(os.path.join(root, package["license_file"])))
    for directory, _, files in os.walk(root):
        for name in files:
            if LICENSE_FILE.match(name) and not SOURCE_FILE.search(name):
                paths.add(os.path.join(directory, name))
    # a license in a subdirectory only covers that part of the crate
    if any(os.path.dirname(p) == root for p in paths) or package["license_file"]:
        fallback = None
    elif package["name"] in FALLBACKS:
        fallback = FALLBACKS[package["name"]]
    elif "Apache-2.0" in re.split(r"\s+OR\s+|\s*/\s*", package["license"] or ""):
        fallback = "Apache-2.0.txt"
    else:
        return []
    texts = [
        (os.path.relpath(p, root).replace(os.sep, "/"), read(p)) for p in sorted(paths)
    ]
    if fallback:
        texts.insert(0, ("LICENSE", read(os.path.join(TEXTS, fallback))))
    return texts


def main():
    if len(sys.argv) < 3:
        sys.exit(__doc__)
    output, target, *features = sys.argv[1:]
    metadata = json.loads(
        subprocess.run(
            ["cargo", "metadata", "--format-version=1", "--locked"]
            + ["--filter-platform", target, *features],
            check=True,
            stdout=subprocess.PIPE,
        ).stdout
    )

    crates = shipped_crates(metadata)
    missing = []
    users = {}  # text -> crates it applies to, so shared texts appear once
    for package in crates:
        texts = license_texts(package)
        if not texts:
            missing.append(f"{package['name']} {package['version']}: {package['license']}")
        for name, text in texts:
            users.setdefault(text, []).append(
                f"{package['name']} {package['version']} ({name})"
            )
    if missing:
        sys.exit(
            "No license text found for these crates, see "
            ".github/scripts/collect-licenses.py for how to fix this:\n  "
            + "\n  ".join(missing)
        )

    line = "=" * 80
    with open(output, "w", encoding="utf-8", newline="\n") as out:
        out.write(
            "The Wörterbuch binaries contain the third party software listed below.\n"
            "The license texts follow after the list. The source code of each component\n"
            "is available at the given address.\n\n"
        )
        for p in crates:
            source = f"https://crates.io/crates/{p['name']}/{p['version']}"
            if not (p["source"] or "").startswith("registry+"):
                source = p["source"] or p["repository"]
            out.write(f"{p['name']} {p['version']}\n")
            out.write(f"    License: {p['license'] or 'see license text'}\n")
            out.write(f"    Source:  {source}\n")
        for text, used_by in users.items():
            out.write(f"\n{line}\nThe following text applies to:\n")
            out.writelines(f"  - {user}\n" for user in used_by)
            out.write(f"{line}\n\n{text}\n")
    print(f"{output}: {len(crates)} crates, {len(users)} license texts")


if __name__ == "__main__":
    main()
