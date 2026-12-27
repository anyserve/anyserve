#!/usr/bin/env python3
"""Bump release version atomically across Rust, Python, Helm, Compose, and Console.

Usage:
    python3 scripts/bump-version.py 0.7.0
    python3 scripts/bump-version.py v0.7.0 --dry-run
    python3 scripts/bump-version.py 0.7.0 --chart-version 0.7.0
"""

from __future__ import annotations

import argparse
from pathlib import Path
import re
import subprocess
import sys

SEMVER_RE = re.compile(r"^[0-9]+\.[0-9]+\.[0-9]+(?:-[0-9A-Za-z.-]+)?$")


def replace_exact(text: str, pattern: str, repl: str, label: str, *, flags: int = 0, count: int = 0) -> str:
    updated, matched = re.subn(pattern, repl, text, count=count, flags=flags)
    if matched < 1:
        raise RuntimeError(f"{label}: expected at least 1 match for pattern {pattern!r}, found {matched}")
    return updated


def bump_all(root: Path, version: str, *, chart_version: str | None, dry_run: bool, skip_lock: bool) -> list[str]:
    rules: list[tuple[str, list[tuple[str, str, int, int]]]] = [
        ("Cargo.toml", [(r'(\[workspace\.package\][^\[]*?^version\s*=\s*")[^"]+(")', rf'\g<1>{version}\g<2>', re.M | re.S, 0)]),
        ("clients/python/pyproject.toml", [(r'(\[project\][^\[]*?^version\s*=\s*")[^"]+(")', rf'\g<1>{version}\g<2>', re.M | re.S, 0)]),
        ("deploy/helm/anyserve/Chart.yaml", [
            (r'^(appVersion:\s*")[^"]+("\s*)$', rf'\g<1>{version}\g<2>', re.M, 0),
            *([(r'^(version:\s*)[^\s]+(\s*)$', rf'\g<1>{chart_version}\g<2>', re.M, 1)] if chart_version is not None else []),
        ]),
        ("deploy/vps/docker-compose.yml", [(r"(ghcr\.io/anyserve/anyserve:v)[^\s}]+", rf"\g<1>{version}", 0, 0)]),
        ("console/src/ConnectWorkerModal.tsx", [
            (r"(/releases/download/v)[^/]+(/)", rf"\g<1>{version}\g<2>", 0, 0),
            (r"(anyserve-v)[0-9]+\.[0-9]+\.[0-9]+(?:-[0-9A-Za-z.-]+?)?(-(x86_64|aarch64)-)", rf"\g<1>{version}\g<2>", 0, 0),
        ]),
    ]

    planned: list[tuple[Path, str]] = []
    for rel, patterns in rules:
        path = root / rel
        updated = path.read_text(encoding="utf-8")
        for pat, repl, flags, count in patterns:
            updated = replace_exact(updated, pat, repl, rel, flags=flags, count=count)
        planned.append((path, updated))

    changed: list[str] = []
    for path, content in planned:
        rel = str(path.relative_to(root))
        if path.read_text(encoding="utf-8") != content:
            changed.append(rel)
            if not dry_run:
                path.write_text(content, encoding="utf-8")

    if not dry_run and not skip_lock and (root / "Cargo.lock").exists():
        subprocess.run(["cargo", "metadata", "--offline", "--format-version", "1"], cwd=root, stdout=subprocess.DEVNULL, check=True)
        changed.append("Cargo.lock")

    if not dry_run:
        subprocess.run([sys.executable, str(root / "scripts/check-release-version.py"), f"v{version}"], cwd=root, check=True)

    return changed


def main() -> int:
    parser = argparse.ArgumentParser(description="Atomically bump AnyServe release version.")
    parser.add_argument("version", help="Target SemVer version (e.g. 0.7.0 or v0.7.0)")
    parser.add_argument("--chart-version", default=None, help="Optional Helm Chart.yaml version bump")
    parser.add_argument("--root", default=None, help="Override repository root directory")
    parser.add_argument("--dry-run", action="store_true", help="Preview files to update without writing")
    parser.add_argument("--skip-lock", action="store_true", help="Skip refreshing Cargo.lock via cargo metadata")
    args = parser.parse_args()

    version = args.version.strip().removeprefix("v")
    if not SEMVER_RE.match(version):
        sys.exit(f"Invalid SemVer version: {args.version!r} (expected e.g. 0.7.0 or 0.7.0-rc.1)")
    if args.chart_version is not None and not SEMVER_RE.match(args.chart_version):
        sys.exit(f"Invalid Helm chart version: {args.chart_version!r}")

    root = Path(args.root).resolve() if args.root else Path(__file__).resolve().parents[1]
    changed = bump_all(root, version, chart_version=args.chart_version, dry_run=args.dry_run, skip_lock=args.skip_lock)

    print("Dry run (no files modified)" if args.dry_run else f"Bumped release version to v{version}")
    for rel in changed:
        print(f"  - {rel}")

    if not args.dry_run:
        print("\nNext steps to publish release:")
        print(f'  git commit -am "release: v{version}"')
        print(f'  git tag -a v{version} -m "v{version}"')
        print(f"  git push origin main v{version}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
