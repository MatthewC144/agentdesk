"""Check the complete journal and projection. Exit 1 for invalid data."""
import argparse
import json
import re

from lab import call


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("run")
    args = parser.parse_args()
    if not re.fullmatch(r"[A-Za-z0-9_-]{1,64}", args.run):
        parser.error("Invalid run ID")
    result = call("GET", f"/runs/{args.run}/verify")
    print(json.dumps(result, indent=2))
    return 0 if result["valid"] else 1


if __name__ == "__main__":
    raise SystemExit(main())
