"""Compare CLI help and all eight generation model/format pairs across binaries."""

import argparse
import csv
import hashlib
import json
from pathlib import Path
import subprocess
import tempfile


def generate(binary, destination, model, output_format, rows_per_file=17, row_overrides=()):
    command = [
        str(binary), "gen", "--model", model, "--format", output_format,
        "--size", "0.00001", "--seed", "42", "--as-of", "2026-11-21",
        "--workers", "2", "--rows-per-file", str(rows_per_file), "--output", str(destination),
    ]
    for override in row_overrides:
        command.extend(("--rows", override))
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
    parser.add_argument("--retail-flush-boundary", action="store_true", help="Also compare 50,001 rows per retail CSV channel across the periodic flush boundary")
    parser.add_argument("--parquet-batch-boundary", action="store_true", help="Also compare typed ecommerce and retail Parquet batches with trailing rows")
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
    cases = [(f"{model}-{output_format}", model, output_format, {})
             for model in ("ecommerce", "ecommerce-ds", "financial", "medical")
             for output_format in ("csv", "parquet")]
    if args.retail_flush_boundary:
        cases.append(("retail-flush-boundary", "ecommerce-ds", "csv", {
            "rows_per_file": 50001,
            "row_overrides": ("store_sales=50001", "catalog_sales=50001", "web_sales=50001"),
        }))
    if args.parquet_batch_boundary:
        cases.extend((
            ("ecommerce-parquet-batch-boundary", "ecommerce", "parquet", {
                "rows_per_file": 65537,
                "row_overrides": ("order_headers=65537", "order_items=65537"),
            }),
            ("retail-parquet-batch-boundary", "ecommerce-ds", "parquet", {
                "rows_per_file": 65537,
                "row_overrides": ("store_sales=65537", "catalog_sales=65537", "web_sales=65537"),
            }),
        ))
    for name, model, output_format, controls in cases:
        before, before_hashes = generate(args.before.resolve(), evidence / f"{name}-before", model, output_format, **controls)
        after, after_hashes = generate(args.after.resolve(), evidence / f"{name}-after", model, output_format, **controls)
        if before_hashes != after_hashes:
            raise ValueError(f"Generated file bytes differ: {name}")
        for field in ("dataset_id", "identity", "manifest_version", "format", "complete", "files", "workers"):
            if before[field] != after[field]:
                raise ValueError(f"Manifest {field} differs: {name}")
        if name in ("ecommerce-parquet-batch-boundary", "retail-parquet-batch-boundary"):
            tables = ("fact_orders_header", "fact_order_items") if model == "ecommerce" else ("fact_store_sales", "fact_catalog_sales", "fact_web_sales")
            for table in tables:
                files = [entry for entry in after["files"] if entry["table"] == table]
                if len(files) != 1 or files[0]["rows"] != 65537:
                    raise ValueError(f"Parquet batch fixture did not produce one 65,537-row shard: {table}")
        if name == "retail-flush-boundary":
            for table, key in (("fact_store_sales", "ss_ticket_number"), ("fact_catalog_sales", "cs_order_number"), ("fact_web_sales", "ws_order_number")):
                files = [entry for entry in after["files"] if entry["table"] == table]
                if len(files) != 1 or files[0]["rows"] != 50001:
                    raise ValueError(f"Flush-boundary fixture did not produce one 50,001-row shard: {table}")
                with (evidence / f"{name}-after" / files[0]["name"]).open(newline="", encoding="utf-8") as source:
                    rows = csv.reader(source)
                    key_index = next(rows).index(key)
                    count = 0
                    for count, row in enumerate(rows, 1):
                        if int(row[key_index]) != count:
                            raise ValueError(f"Noncontiguous physical CSV keys: {table}")
                    if count != 50001:
                        raise ValueError(f"Physical CSV rows differ from the requested flush-boundary count: {table}")
        results.append({"case": name, "files": len(after_hashes), "dataset_id": after["dataset_id"]})
        print(f"PASS {name}: {len(after_hashes)} byte-identical files", flush=True)
    (evidence / "summary.json").write_text(json.dumps({"status": "passed", "command_cases": len(command_cases), "retail_flush_boundary": args.retail_flush_boundary, "parquet_batch_boundary": args.parquet_batch_boundary, "cases": results}, indent=2) + "\n")


if __name__ == "__main__":
    main()
