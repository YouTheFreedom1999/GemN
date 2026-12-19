"""Run GemN models and check that each injected fault is detected."""

import argparse
import os
from pathlib import Path
import subprocess
import tempfile


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("jar", type=Path, help="path to tla2tools.jar")
    parser.add_argument("--verbose", action="store_true", help="include TLC traces")
    args = parser.parse_args()
    jar = args.jar.resolve(strict=True)
    for module, config, invariant in [
        ("GemN", "GemN", None),
        ("GemN", "TooWide", "NoLate"),
        ("GemN", "EarlyCredit", "OnTime"),
        ("GemN", "ForgetDebit", "OneSlot"),
        ("Backpressure", "Backpressure", None),
        ("Backpressure", "DropBusy", "Kept"),
        ("Backpressure", "DebitBusy", "Balance"),
        ("Backpressure", "MissWake", "OnSchedule"),
    ]:
        with tempfile.TemporaryDirectory(prefix="gemn-tlc-") as temp:
            result = subprocess.run(
                [os.environ.get("JAVA", "java"), "-XX:+UseParallelGC", "-Xmx256m",
                 "-jar", str(jar), "-workers", "1", "-noGenerateSpecTE",
                 "-metadir", temp, "-config", config + ".cfg", module + ".tla"],
                cwd=Path(__file__).resolve().parent,
                stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True,
            )
        if invariant is None:
            ok = result.returncode == 0 and "No error has been found" in result.stdout
        else:
            msg = f"Error: Invariant {invariant} is violated."
            ok = result.returncode == 12 and msg in result.stdout
        if args.verbose or not ok:
            print(result.stdout)
        if not ok:
            raise SystemExit(f"{config}: unexpected TLC result")
        status = f"detected {invariant}" if invariant else "no violation"
        stats = next(line for line in result.stdout.splitlines() if "states generated," in line)
        print(f"{config}: {status}. {stats}")


if __name__ == "__main__":
    main()
