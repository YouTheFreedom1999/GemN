"""TLC inputs -> GemN -> TLC conformance check for Backpressure.tla."""

import argparse
import copy
import json
import os
from pathlib import Path
import re
import shutil
import subprocess
import tempfile

HERE = Path(__file__).resolve().parent
INVARIANTS = "Kept Balance OnSchedule Complete"


def tlc(args, work, module, config, violation=None):
    (work / "Run.cfg").write_text(config)
    result = subprocess.run(
        [os.environ.get("JAVA", "java"), "-XX:+UseParallelGC", "-Xmx256m", "-jar",
         str(args.jar), "-workers", "1", "-noGenerateSpecTE", "-config", "Run.cfg",
         module + ".tla"], cwd=work, stdout=subprocess.PIPE, stderr=subprocess.STDOUT,
        text=True, timeout=120,
    )
    out = result.stdout
    if violation:
        ok = result.returncode == 12 and f"Invariant {violation} is violated." in out
    else:
        ok = result.returncode == 0 and "No error has been found" in out
    if args.verbose or not ok:
        print(out)
    if not ok:
        raise SystemExit(f"{module}: unexpected TLC result (expected {violation or 'success'})")
    label = f"detected {violation}" if violation else module
    print(label, next(s for s in out.splitlines() if "states generated," in s))
    return out


def rust(inputs):
    cases = "\n".join(" ".join(map(str, case)) for case in inputs)
    result = subprocess.run(
        ["cargo", "test", "--locked", "--test", "components", "replay_backpressure_inputs",
         "--", "--exact", "--nocapture"], cwd=HERE.parent,
        env={**os.environ, "GEMN_TLA_INPUTS": cases}, check=True, text=True,
        stdout=subprocess.PIPE, timeout=180,
    )
    traces = {}
    for line in result.stdout.splitlines():
        # libtest may prefix the first row with the test name on a single CPU.
        _, marker, payload = line.partition("GEMN_TRACE ")
        if marker:
            case, source, deliveries, refunds = json.loads(payload)
            key = tuple(case)
            if key in traces:
                raise SystemExit(f"duplicate Rust trace for {key}")
            traces[key] = [source, deliveries, refunds]
    if set(inputs) != traces.keys():
        raise SystemExit(f"Rust input mismatch: {set(inputs) ^ traces.keys()}")
    print(f"{len(traces)} inputs matched in Single/1, Chip/1 and Chip/2")
    return traces


def literal(value):
    # Never interpolate arbitrary output as TLA+ source.
    if type(value) is int and value >= 0:
        return str(value)
    if isinstance(value, (list, tuple)):
        return "<<" + ",".join(map(literal, value)) + ">>"
    raise ValueError(f"expected an array of unsigned integers, got {value!r}")


def check(args, work, traces, violation=None):
    data = " @@\n".join(f"({literal(k)} :> {literal(v)})" for k, v in traces.items())
    (work / "CheckTrace.tla").write_text(
        "---- MODULE CheckTrace ----\nEXTENDS Replay\nRustRuns ==\n" + data + "\n====\n"
    )
    tlc(args, work, "CheckTrace", f"""INIT ReplayInit
NEXT ReplayNext
CONSTANTS Fault = "none" Observed <- RustRuns
INVARIANTS {INVARIANTS} Coverage SourceMatches DeliveryMatches RefundMatches
""", violation)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("jar", type=Path)
    parser.add_argument("--verbose", action="store_true", help="print TLC counterexamples")
    args = parser.parse_args()
    args.jar = args.jar.resolve(strict=True)
    with tempfile.TemporaryDirectory(prefix="gemn-replay-") as tmp:
        work = Path(tmp)
        for name in ("Backpressure.tla", "Replay.tla"):
            shutil.copy(HERE / name, work)
        out = tlc(args, work, "Replay", f"""INIT ExportInit
NEXT ReplayNext
CONSTANTS Fault = "none" Observed = FALSE
INVARIANTS {INVARIANTS}
""")
        inputs = [tuple(map(int, row.split(","))) for row in
                  re.findall(r'^<<"GEMN_INPUT", <<([\d, ]+)>>>>$', out, re.MULTILINE)]
        if len(inputs) != 54 or len(set(inputs)) != 54:
            raise SystemExit("expected exactly 54 distinct TLC inputs")
        traces = rust(inputs)
        check(args, work, traces)
        # Corrupt one field or stream at a time. A parser error is never a pass.
        for name in ("SourceMatches", "DeliveryMatches", "RefundMatches"):
            bad = copy.deepcopy(traces)
            source, deliveries, refunds = bad[0, 1, 3]
            if name == "SourceMatches":
                source[1][5] = 0  # false debit on Busy, with correct packet arrivals
            elif name == "DeliveryMatches":
                deliveries.pop()  # omit the last packet
            else:
                refunds[0][1] = 2  # wrong credit identity at the right time
            check(args, work, bad, name)
        print("PASS: Rust traces conform and all three corruptions were detected.")


if __name__ == "__main__":
    main()
