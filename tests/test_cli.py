"""The documented command has to work from a clean directory, in a fresh process."""
from __future__ import annotations

import os
import subprocess
import sys
from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parents[1]


def test_demo_command_runs_end_to_end(tmp_path):
    env = dict(os.environ)
    env["PYTHONPATH"] = str(REPO_ROOT / "src")
    root = tmp_path / "data"

    completed = subprocess.run(
        [sys.executable, "-m", "retail_pipeline.cli", "demo", "--root", str(root), "--days", "2", "--orders", "20"],
        capture_output=True,
        text=True,
        env=env,
        cwd=str(tmp_path),
        timeout=600,
    )

    assert completed.returncode == 0, completed.stderr
    assert '"status": "published"' in completed.stdout
    partitions = sorted(p.name for p in (root / "warehouse" / "orders").glob("dt=*"))
    assert partitions == ["dt=2026-12-01", "dt=2026-12-02"]
    assert (root / "reports" / "orders" / "dt=2026-12-01" / "manifest.json").exists()

    verify = subprocess.run(
        [sys.executable, "-m", "retail_pipeline.cli", "verify", "--root", str(root)],
        capture_output=True,
        text=True,
        env=env,
        cwd=str(tmp_path),
        timeout=600,
    )
    assert verify.returncode == 0, verify.stderr
    assert "2026-12-01" in verify.stdout
