#!/usr/bin/env python3
"""Runnable template for a PythonAction script."""

import json
import os
import sys
from urllib.parse import quote, urlencode
from urllib.request import Request, urlopen


def smartdata_url(path, query):
    base = os.environ["SMARTDATA_URL"].rstrip("/")
    return f"{base}/smartdata/records/{path}?{urlencode(query)}"


def parse_records(body):
    records = body.get("records", [])
    # SmartData deployments may serialize the records member as a JSON string.
    if isinstance(records, str):
        records = json.loads(records)
    if isinstance(records, dict):
        records = [records]
    if not isinstance(records, list):
        raise ValueError("SmartData response did not contain a records array")
    return records


def get_json(path, query):
    with urlopen(smartdata_url(path, query), timeout=60) as response:
        return json.load(response)


def read_pipeline_input():
    input_ref = os.environ.get("SMARTDATA_INPUT_REF")
    if input_ref:
        reference = json.loads(input_ref)
        storage = reference["storage"]
        collection = quote(reference["collection"], safe="")
        ids = reference["ids"]
        records = []
        for record_id in ids:
            body = get_json(f"{collection}/{int(record_id)}", {"storage": storage})
            records.extend(parse_records(body))
        return records

    collection = quote(os.environ["SMARTDATA_COLLECTION"], safe="")
    query = [("storage", os.environ.get("SMARTDATA_STORAGE", "public"))]
    for condition in os.environ.get("SMARTDATA_FILTER", "").split(";"):
        if condition:
            query.append(("filter", condition))

    includes = os.environ.get("SMARTDATA_INCLUDES")
    if includes:
        query.append(("includes", includes))
    dateattr = os.environ.get("SMARTDATA_DATEATTR")
    if dateattr and os.environ.get("SMARTDATA_START"):
        query.append(("filter", f"{dateattr},gt,{os.environ['SMARTDATA_START']}"))
    if dateattr and os.environ.get("SMARTDATA_END"):
        query.append(("filter", f"{dateattr},lt,{os.environ['SMARTDATA_END']}"))
    if os.environ.get("SMARTDATA_ORDER"):
        query.append(("order", os.environ["SMARTDATA_ORDER"]))
    query.append(("size", os.environ.get("SMARTDATA_SIZE", "100")))
    return parse_records(get_json(collection, query))


def write_output(records):
    if not records:
        raise ValueError("The script produced no records to persist")

    storage = os.environ["SMARTDATA_OUTPUT_STORAGE"]
    collection = os.environ["SMARTDATA_OUTPUT_COLLECTION"]
    query = urlencode({
        "storage": storage,
        "apptoken": os.environ["SMARTDATA_APPTOKEN"],
    })
    # Build the POST URL directly; the app token must never be logged.
    url = f"{os.environ['SMARTDATA_URL'].rstrip('/')}/smartdata/records/{quote(collection, safe='')}?{query}"
    request = Request(
        url,
        data=json.dumps(records, separators=(",", ":")).encode("utf-8"),
        headers={"Content-Type": "application/json", "Accept": "application/json"},
        method="POST",
    )
    with urlopen(request, timeout=60) as response:
        raw_ids = response.read().decode("utf-8").strip()
    ids = [int(value.strip()) for value in raw_ids.split(",") if value.strip()]
    if not ids:
        raise ValueError("SmartData did not return created record IDs")
    return {"storage": storage, "collection": collection, "ids": ids}


def main():
    records = read_pipeline_input()
    parameters = json.loads(os.environ.get("SMARTDATA_PARAMETERS", "{}"))

    # Replace this with the actual transformation. This example keeps all rows.
    minimum = parameters.get("minimum")
    if minimum is not None:
        records = [row for row in records if row.get("value", minimum) >= minimum]

    output_ref = write_output(records)
    # stdout is a strict machine-readable protocol: print only this reference.
    print(json.dumps(output_ref, separators=(",", ":")))
    print(f"Persisted {len(records)} records.", file=sys.stderr)


if __name__ == "__main__":
    try:
        main()
    except Exception as exc:
        # Exception messages can contain request URLs with the app token.
        print(f"PythonAction failed ({type(exc).__name__})", file=sys.stderr)
        raise SystemExit(1)
