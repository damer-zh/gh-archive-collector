"""ЛР6: register v2 and verify an incompatible schema against Schema Registry."""
from __future__ import annotations
import argparse
import json
import urllib.error
import urllib.request
from pathlib import Path


def request(url: str, method: str, body: object | None = None) -> tuple[int, str]:
    data = None if body is None else json.dumps(body).encode()
    req = urllib.request.Request(url, data=data, method=method, headers={"Content-Type": "application/vnd.schemaregistry.v1+json"})
    try:
        with urllib.request.urlopen(req) as response:
            return response.status, response.read().decode()
    except urllib.error.HTTPError as error:
        return error.code, error.read().decode()


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--registry", default="http://localhost:8081")
    ap.add_argument("--topic", default="github-events")
    args = ap.parse_args()
    base = args.registry.rstrip("/")
    subject = f"{args.topic}-value"
    schema = Path("schemas/event.v2.avsc").read_text(encoding="utf-8")
    status, result = request(f"{base}/subjects/{subject}/versions", "POST", {"schema": schema, "schemaType": "AVRO"})
    print(f"register-v2 status={status} body={result}")
    bad = Path("schemas/event.incompatible.avsc").read_text(encoding="utf-8")
    status, result = request(f"{base}/compatibility/subjects/{subject}/versions/latest", "POST", {"schema": bad, "schemaType": "AVRO"})
    print(f"compatibility status={status} body={result}")
    status, result = request(f"{base}/subjects/{subject}/versions", "POST", {"schema": bad, "schemaType": "AVRO"})
    print(f"incompatible-register status={status} body={result}")
    if status != 409:
        raise SystemExit("Ожидался HTTP 409 для несовместимой схемы")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
