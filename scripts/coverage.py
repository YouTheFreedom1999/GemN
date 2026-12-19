"""Measure only GemN library sources, using rustup's matching llvm-tools component."""
import json
import os
from pathlib import Path
import subprocess
import tempfile


def main():
    root = Path(__file__).resolve().parents[1]
    os.chdir(root)
    libdir = subprocess.check_output(["rustc", "--print", "target-libdir"], text=True)
    tools = Path(libdir.strip()).parent / "bin"
    cov = tools / "llvm-cov"
    if not cov.is_file():
        raise SystemExit("Run rustup component add llvm-tools with the active toolchain")

    target = root / "target" / "instrumented"
    target.mkdir(parents=True, exist_ok=True)
    with tempfile.TemporaryDirectory(dir=target) as temp:
        work = Path(temp)
        env = dict(os.environ, CARGO_TARGET_DIR=str(target),
                   RUSTFLAGS="-C instrument-coverage",
                   LLVM_PROFILE_FILE=str(work / "%p-%m.profraw"))
        result = subprocess.run(
            ["cargo", "test", "--locked", "--all-features", "--all-targets",
             "--message-format=json-render-diagnostics"],
            env=env, stdout=subprocess.PIPE, text=True)
        if result.returncode:
            print(result.stdout)
            raise SystemExit(result.returncode)
        binaries = []
        for line in result.stdout.splitlines():
            if not line.startswith("{"):
                continue
            item = json.loads(line)
            if item.get("reason") == "compiler-artifact" and item["executable"] and item["profile"]["test"]:
                binaries.extend(["-object", item["executable"]])
        if not binaries:
            raise SystemExit("No test binaries found")
        profile = work / "merged.profdata"
        subprocess.run([tools / "llvm-profdata", "merge", "-sparse",
                        *work.glob("*.profraw"), "-o", profile], check=True)
        options = ["-instr-profile", profile, *binaries, "--sources", root / "src"]
        subprocess.run([cov, "report", *options], check=True)
        output = target / "lines.txt"
        with output.open("w") as report:
            subprocess.run([cov, "show", *options], stdout=report, check=True)
        print(f"Per-line counts in {output.relative_to(root)}")


if __name__ == "__main__":
    main()
