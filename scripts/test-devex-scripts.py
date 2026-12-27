#!/usr/bin/env python3
"""Automated hermetic tests for DevEx installer and release bump scripts."""

from __future__ import annotations

import functools
import hashlib
from http.server import SimpleHTTPRequestHandler, ThreadingHTTPServer
import importlib.util
import io
import os
from pathlib import Path
import shutil
import stat
import subprocess
import sys
import tarfile
import tempfile
import threading
import unittest

ROOT = Path(__file__).resolve().parents[1]
INSTALL_SH = ROOT / "scripts/install.sh"
INSTALL_PS1 = ROOT / "scripts/install.ps1"
BUMP_SCRIPT = ROOT / "scripts/bump-version.py"


class QuietHandler(SimpleHTTPRequestHandler):
    def log_message(self, format: str, *args: object) -> None:  # noqa: A002
        return


def run_install_sh_against_fixture(tmp_path: Path, *, tamper: bool) -> tuple[subprocess.CompletedProcess[str], Path]:
    tag, target = "v9.8.7", "x86_64-unknown-linux-gnu"
    serve_dir, install_dir = tmp_path / "serve", tmp_path / "bin"
    serve_dir.mkdir()

    archive_path = serve_dir / f"anyserve-{tag}-{target}.tar.gz"
    binary_script = f"#!/bin/sh\necho 'anyserve {tag}'\n".encode("utf-8")
    with tarfile.open(archive_path, "w:gz") as tf:
        info = tarfile.TarInfo(name=f"anyserve-{tag}-{target}/anyserve")
        info.size, info.mode = len(binary_script), 0o755
        tf.addfile(info, io.BytesIO(binary_script))

    digest = "0" * 64 if tamper else hashlib.sha256(archive_path.read_bytes()).hexdigest()
    (serve_dir / f"anyserve-{tag}-SHA256SUMS.txt").write_text(f"{digest}  {archive_path.name}\n", encoding="utf-8")

    server = ThreadingHTTPServer(("127.0.0.1", 0), functools.partial(QuietHandler, directory=str(serve_dir)))
    threading.Thread(target=server.serve_forever, daemon=True).start()
    try:
        env = os.environ | {
            "ANYSERVE_VERSION": tag,
            "ANYSERVE_INSTALL_DIR": str(install_dir),
            "ANYSERVE_BASE_URL": f"http://127.0.0.1:{server.server_address[1]}",
            "ANYSERVE_TARGET": target,
        }
        res = subprocess.run(["sh", str(INSTALL_SH)], env=env, capture_output=True, text=True, check=False)
        return res, install_dir / "anyserve"
    finally:
        server.shutdown()
        server.server_close()


class DevExScriptsTest(unittest.TestCase):
    def test_install_sh_downloads_verifies_and_installs(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            res, installed = run_install_sh_against_fixture(Path(tmp), tamper=False)
            self.assertEqual(res.returncode, 0, msg=f"stdout={res.stdout}\nstderr={res.stderr}")
            self.assertIn("Verified SHA-256 checksum.", res.stdout)
            self.assertTrue(installed.is_file())
            self.assertTrue(bool(installed.stat().st_mode & stat.S_IXUSR))
            run_bin = subprocess.run([str(installed)], capture_output=True, text=True, check=True)
            self.assertEqual(run_bin.stdout.strip(), "anyserve v9.8.7")

    def test_install_sh_rejects_tampered_checksum(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            res, installed = run_install_sh_against_fixture(Path(tmp), tamper=True)
            self.assertNotEqual(res.returncode, 0)
            self.assertIn("SHA-256 checksum mismatch", res.stderr)
            self.assertFalse(installed.exists())

    def test_install_ps1_security_invariants(self) -> None:
        text = INSTALL_PS1.read_text(encoding="utf-8")
        for needle in (
            "Set-StrictMode -Version Latest",
            "$ErrorActionPreference = 'Stop'",
            "Get-FileHash -Path $ArchivePath -Algorithm SHA256",
            "SHA-256 checksum mismatch",
        ):
            self.assertIn(needle, text)
        self.assertNotIn("Invoke-Expression", text)

    def test_bump_version_dry_run_and_isolated_bump(self) -> None:
        dry = subprocess.run([sys.executable, str(BUMP_SCRIPT), "9.9.9", "--dry-run"], cwd=ROOT, capture_output=True, text=True, check=False)
        self.assertEqual(dry.returncode, 0, msg=dry.stderr)
        self.assertIn("Cargo.toml", dry.stdout)
        self.assertIn("console/src/ConnectWorkerModal.tsx", dry.stdout)

        files = [
            "Cargo.toml",
            "clients/python/pyproject.toml",
            "deploy/helm/anyserve/Chart.yaml",
            "deploy/vps/docker-compose.yml",
            "console/src/ConnectWorkerModal.tsx",
            "scripts/check-release-version.py",
        ]
        with tempfile.TemporaryDirectory() as tmp:
            fake_root = Path(tmp)
            for rel in files:
                dst = fake_root / rel
                dst.parent.mkdir(parents=True, exist_ok=True)
                shutil.copy2(ROOT / rel, dst)

            res = subprocess.run(
                [sys.executable, str(BUMP_SCRIPT), "9.9.9-rc.1", "--chart-version", "9.9.9-rc.1", "--root", str(fake_root), "--skip-lock"],
                capture_output=True, text=True, check=False,
            )
            self.assertEqual(res.returncode, 0, msg=f"stdout={res.stdout}\nstderr={res.stderr}")
            check = subprocess.run(
                [sys.executable, str(fake_root / "scripts/check-release-version.py"), "v9.9.9-rc.1"],
                capture_output=True, text=True, check=False,
            )
            self.assertEqual(check.returncode, 0, msg=check.stderr)
            self.assertEqual(check.stdout.strip(), "9.9.9-rc.1")
            chart_text = (fake_root / "deploy/helm/anyserve/Chart.yaml").read_text(encoding="utf-8")
            self.assertIn("version: 9.9.9-rc.1", chart_text)
            self.assertIn('appVersion: "9.9.9-rc.1"', chart_text)

    def test_ci_changes_classifier(self) -> None:
        spec = importlib.util.spec_from_file_location("ci_changes", ROOT / "scripts/ci-changes.py")
        assert spec and spec.loader
        mod = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(mod)

        docs_only = mod.classify_paths(["README.md", "docs/deployment.md", "website/src/content/docs/index.mdx"], full=False)
        for key in ("rust", "python", "console", "cloudflare", "bench", "container"):
            self.assertFalse(docs_only[key])

        rust_change = mod.classify_paths(["crates/anyserve-core/src/lib.rs"], full=False)
        self.assertTrue(rust_change["rust"] and rust_change["python"])
        self.assertEqual(rust_change["python_versions"], ["3.12"])
        self.assertFalse(rust_change["bench"] or rust_change["container"] or rust_change["rust_direct"])

        targeted = mod.classify_paths(["bench/load/console.py", ".dockerignore", "crates/anyserve-cli/tests/direct_runtime_e2e.rs"], full=False)
        self.assertTrue(targeted["bench"] and targeted["container"] and targeted["rust_direct"])

        ci_workflow = mod.classify_paths([".github/workflows/anyserve-ci.yml"], full=False)
        for key in ("rust", "python", "console", "cloudflare", "helm"):
            self.assertTrue(ci_workflow[key], f"expected {key}=True when CI workflow changes")
        self.assertFalse(ci_workflow["bench"] or ci_workflow["container"] or ci_workflow["rust_direct"])

        full_mode = mod.classify_paths(["README.md"], full=True)
        for key in ("rust", "rust_direct", "python", "console", "cloudflare", "bench", "container", "helm"):
            self.assertTrue(full_mode[key], f"expected {key}=True in full mode")
        self.assertEqual(full_mode["python_versions"], ["3.10", "3.12", "3.14"])


if __name__ == "__main__":
    unittest.main(verbosity=2)
