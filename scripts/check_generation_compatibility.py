"""Compare CLI help and all eight generation model/format pairs across binaries."""

import argparse
import hashlib
import json
from pathlib import Path
import subprocess
import tempfile


def generate(binary, destination, model, output_format):
    command = [
        str(binary), "gen", "--model", model, "--format", output_format,
        "--size", "0.00001", "--seed", "42", "--as-of", "2026-11-21",
        "--workers", "2", "--rows-per-file", "17", "--output", str(destination),
    ]
    with destination.with_suffix(".log").open("wb") as log:
        subprocess.run(command, stdout=log, stderr=subprocess.STDOUT, check=True)
    manifest = json.loads((destination / "manifest.json").read_text())
    if not manifest["complete"] or not manifest["files"]:
        raise ValueError(f"Incomplete or empty fixture: {destination}")
    hashes = {
        path.name: hashlib.sha256(path.read_bytes()).hexdigest()
        for path in destination.iterdir() if path.name != "manifest.json"
    }
    return manifest, hashes


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("before", type=Path)
    parser.add_argument("after", type=Path)
    args = parser.parse_args()
    evidence = Path(tempfile.mkdtemp(prefix="gengo-compatibility-"))
    print(f"Evidence: {evidence}", flush=True)
    command_cases = [[], ["--help"], ["gen", "--help"], ["db", "--help"], ["load", "--help"], ["bench", "--help"]]
    for index, arguments in enumerate(command_cases):
        outputs = []
        for label, binary in (("before", args.before), ("after", args.after)):
            output = subprocess.run([str(binary.resolve()), *arguments], stdout=subprocess.PIPE, stderr=subprocess.STDOUT, check=True).stdout
            (evidence / f"help-{index}-{label}.log").write_bytes(output)
            outputs.append(output)
        if outputs[0] != outputs[1]:
            raise ValueError(f"CLI help differs: {arguments}")
    print(f"PASS CLI help: {len(command_cases)} command cases", flush=True)
    results = []
    for model in ("ecommerce", "ecommerce-ds", "financial", "medical"):
        for output_format in ("csv", "parquet"):
            name = f"{model}-{output_format}"
            before, before_hashes = generate(args.before.resolve(), evidence / f"{name}-before", model, output_format)
            after, after_hashes = generate(args.after.resolve(), evidence / f"{name}-after", model, output_format)
            if before_hashes != after_hashes:
                raise ValueError(f"Generated file bytes differ: {name}")
            for field in ("dataset_id", "identity", "manifest_version", "format", "complete", "files", "workers"):
                if before[field] != after[field]:
                    raise ValueError(f"Manifest {field} differs: {name}")
            results.append({"case": name, "files": len(after_hashes), "dataset_id": after["dataset_id"]})
            print(f"PASS {name}: {len(after_hashes)} byte-identical files", flush=True)
    (evidence / "summary.json").write_text(json.dumps({"status": "passed", "command_cases": len(command_cases), "cases": results}, indent=2) + "\n")


if __name__ == "__main__":
    main()
