#!/usr/bin/env python3
"""Example SmartDataJobs PythonAction script.

Input contract (one JSON object on stdin):
{
  "contractVersion": 1,
  "scriptPath": "sample_processing.py",
  "parameters": {"minimum": 0},
  "input": {"records": [{"timestamp": "...", "value": 12.3}]}
}

Output contract (one JSON object on stdout):
{"records": [...], "summary": {...}}

Only the Python standard library is needed. Keep diagnostics on stderr; stdout
must contain exactly one JSON object for RemotePythonExecutor to parse.
"""

import json
import sys


def main() -> int:
    try:
        request = json.load(sys.stdin)
        params = request.get("parameters") or {}
        input_data = request.get("input") or {}

        records = input_data if isinstance(input_data, list) else input_data.get("records", [])
        if not isinstance(records, list):
            raise ValueError("input.records muss eine Liste sein")

        minimum = float(params.get("minimum", float("-inf")))
        cleaned = []
        for record in records:
            if not isinstance(record, dict) or "value" not in record:
                continue
            value = float(record["value"])
            if value >= minimum:
                cleaned.append({**record, "value": value})

        values = [record["value"] for record in cleaned]
        result = {
            "records": cleaned,
            "summary": {
                "count": len(values),
                "mean": sum(values) / len(values) if values else None,
                "minimum": min(values) if values else None,
                "maximum": max(values) if values else None,
            },
        }
        json.dump(result, sys.stdout, ensure_ascii=False, allow_nan=False)
        sys.stdout.write("\n")
        return 0
    except Exception as exc:
        # Nonzero exit makes PythonAction return a structured execution failure.
        print(f"sample_processing: {exc}", file=sys.stderr)
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
