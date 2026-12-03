#!/usr/bin/env python3
"""Exit immediately AFTER the reported sync writes; don't call Go Close.
This exercises process disappearance, not host loss, power failure or torn writes."""
import os
import pathlib
import subprocess
import sys
import tempfile

root = pathlib.Path(sys.argv[1]).resolve()
for mode in ["rust", "wasmhost"]:
    for batch_size in [1, 64]:
        with tempfile.TemporaryDirectory(dir=root) as db_dir:
            subprocess.run(["bin/direct", db_dir, "seed"], check=True)
            args = ["bin/" + mode, db_dir, "run", "1", str(batch_size), "64"]
            if mode == "wasmhost":
                args.append("bin/guest.wasm")
            result = subprocess.run(
                args,
                env=dict(os.environ, REV="19", EXIT_WITHOUT_CLOSE="1"),
                capture_output=True,
            )
            assert result.returncode == 23, (result.returncode, result.stderr)
            subprocess.run(["bin/direct", db_dir, "verify-change", "64", "19"], check=True)
            print(
                mode,
                f"batch_size={batch_size}",
                "all 64 synced changes and 16,320 untouched records survived exit without Close",
            )
