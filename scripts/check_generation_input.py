"""Capture or compare generation CLI transcripts without generating datasets."""

import argparse
import json
from pathlib import Path
import subprocess
import tempfile


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("before", type=Path)
    parser.add_argument("after", type=Path, nargs="?")
    args = parser.parse_args()
    evidence = Path(tempfile.mkdtemp(prefix="gengo-input-compatibility-"))
    print(f"Evidence: {evidence}", flush=True)
    controls = ["gen", "--seed", "0", "--as-of", "2026-11-21", "--workers", "2", "--rows-per-file", "17"]
    dry = ["--dry-run"]
    cases = []
    for model in ("ecom", "EDS", "f", "  MED  "):
        cases.append((f"summary-{model.strip()}", dry + ["--model", model, "--size", "0.00001", "--format", " CSV ", "--output", "fixture-output"], "", 0))
    cases.extend([
        ("retail-parquet", dry + ["--model", "eds", "--size", "0.00001", "--format", "parquet"], "", 0),
        ("underscores", dry + ["--model", "fin", "--size", "1", "--format", "csv"], "", 0),
        ("interactive", dry, "m\n0.00001\ncsv\n", 0),
        ("invalid-model-first", dry + ["--model", "UNKNOWN"], "", 1),
        ("invalid-size-before-format", dry + ["--model", "m", "--size=-1"], "", 1),
        ("invalid-format", dry + ["--model", "m", "--size", "0.00001", "--format", "json"], "", 1),
        ("model-eof", dry, "", 1),
        ("size-eof", dry + ["--model", "m"], "", 1),
        ("format-eof", dry + ["--model", "m", "--size", "0.00001"], "", 1),
        ("model-blank", dry, "\n", 1),
        ("size-malformed", dry + ["--model", "m"], "not-a-number\n", 1),
        ("size-blank", dry + ["--model", "m"], "\n", 1),
        ("directory-eof-after-counts", ["--model", "m", "--size", "0.00001", "--format", "csv"], "", 1),
        ("directory-blank-after-counts", ["--model", "m", "--size", "0.00001", "--format", "csv", "--output", " "], "", 1),
        ("invalid-override", dry + ["--model", "m", "--size", "0.00001", "--format", "csv", "--rows", "patients=oops"], "", 1),
        ("overflow", dry + ["--model", "f", "--size", "1.7976931348623157e308", "--format", "csv"], "", 1),
    ])
    records = []
    for index, (name, flags, input_text, expected_exit) in enumerate(cases):
        outputs = []
        binaries = (("before", args.before),) if args.after is None else (("before", args.before), ("after", args.after))
        for label, binary in binaries:
            directory = evidence / f"{index}-{label}"
            directory.mkdir()
            result = subprocess.run([str(binary.resolve()), *controls, *flags], input=input_text, capture_output=True, text=True, encoding="utf-8", cwd=directory, timeout=30)
            record = {"case": name, "exit_code": result.returncode, "stdout": result.stdout, "stderr": result.stderr}
            (evidence / f"{index}-{label}.json").write_text(json.dumps(record, indent=2) + "\n", encoding="utf-8")
            if result.returncode != expected_exit or list(directory.iterdir()):
                raise ValueError(f"Unexpected exit or filesystem writes: {name}/{label}")
            outputs.append(record)
        if len(outputs) == 2 and outputs[0] != outputs[1]:
            raise ValueError(f"Input transcript differs: {name}")
        records.append({"case": name, "exit_code": expected_exit})
        print(f"PASS {name}", flush=True)
    (evidence / "summary.json").write_text(json.dumps({"status": "captured" if args.after is None else "passed", "cases": records}, indent=2) + "\n")


if __name__ == "__main__":
    main()
