#!/usr/bin/env python3
"""Product admission worker: prepare an idle template before resuming creation.

Invoked by image_template_preparation.command, with private JSON on stdin.
No Python interpreter is executed inside the guest. Existing guest file-reading
policy is explicit and recorded, never inferred from the benchmark language.
"""
import argparse
import hashlib
import json
from pathlib import Path
import sys
import signal
from types import SimpleNamespace
from prepare import prepare, durable_json


def main():
    def cancelled(_signum, _frame):
        raise SystemExit("template preparation cancelled")
    signal.signal(signal.SIGTERM, cancelled)
    parser = argparse.ArgumentParser()
    parser.add_argument('--api', required=True)
    parser.add_argument('--proxy', required=True)
    parser.add_argument('--read-budget', type=int, default=0)
    args = parser.parse_args()
    request = json.load(sys.stdin)
    output = Path(request['output'])
    if not output.is_absolute():
        raise ValueError('output must be absolute')
    owner = hashlib.sha256(request['api_key'].encode()).hexdigest()
    console = output.parent / ('owner-' + owner + '.credential')
    durable_json(console, {'key': request['api_key'], 'api': args.api})
    image = output.with_suffix('.image')
    # The immutable artifact ref is NOT an OCI digest. Keep its field distinct.
    durable_json(image, {'template_id': request['template_id'], 'source_identity': request['template_id']})
    prepare(SimpleNamespace(console=console, image=image, proxy=args.proxy,
                            output=output, read_budget=args.read_budget))


if __name__ == '__main__':
    main()
