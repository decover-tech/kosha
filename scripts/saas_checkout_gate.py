#!/usr/bin/env python3
"""Phase N gate for a Kosha Cloud cell (#620, #660): verify sandbox limits
(or zero-card gating) on the default `unpaid` plan, and prove that a completed
Stripe Checkout moves the tenant to `launch` and lifts the cap without a
restart.

    KOSHA_HOST=https://api.getkosha.dev KOSHA_ADMIN_KEY=... \\
        python3 scripts/saas_checkout_gate.py [--tenant gate-test]

Steps, each printed as it passes:

1. Create a tenant key with an admin credential (`POST /v1/admin/api-keys`,
   expires in a day). The tenant has no billing account, so it is on the
   catalog's default plan (`unpaid` in k8s/saas/billing-plans.json).
2. Verify the default plan gate:
   - On a zero-card sandbox plan (#660): a first write and search succeed, and
     creating namespaces past the sandbox cap (`namespaces: 2`) is refused with
     403 `namespace_quota_exceeded`.
   - On a zero-allowance plan: the first write is refused with 402
     `free_tier_exceeded`.
3. `POST /v1/billing/checkout` answers a Stripe Checkout URL. Open it and pay
   with a Stripe test card (4242 4242 4242 4242, any future date, any CVC).
4. Wait until `GET /v1/billing` shows the catalog's `upgrade_plan` and a
   payment method on file: Stripe's `checkout.session.completed` webhook
   reached the cell.
5. The previously refused write now succeeds (within one
   `KOSHA_BILLING_REFRESH_SECS`), and a search of it answers.

Nothing here is specific to stage; run it against prod with a throwaway
tenant id before opening sign-up. Uses only the standard library.
"""

from __future__ import annotations

import argparse
import json
import os
import sys
import time
import urllib.error
import urllib.request


def call(host: str, key: str, method: str, path: str, body: dict | None = None):
    """(status, parsed JSON or text) for one request."""
    data = None if body is None else json.dumps(body).encode()
    request = urllib.request.Request(
        host.rstrip("/") + path,
        data=data,
        method=method,
        headers={"authorization": f"Bearer {key}", "content-type": "application/json"},
    )
    try:
        with urllib.request.urlopen(request, timeout=30) as response:
            status, raw = response.status, response.read()
    except urllib.error.HTTPError as err:
        status, raw = err.code, err.read()
    try:
        return status, json.loads(raw or b"null")
    except ValueError:
        return status, raw.decode(errors="replace")


def step(n: int, text: str) -> None:
    print(f"[{n}] {text}", flush=True)


def fail(text: str) -> int:
    print(f"FAIL: {text}", file=sys.stderr)
    return 1


def write(host: str, key: str, namespace: str):
    return call(host, key, "POST", f"/v1/namespaces/{namespace}/documents", {
        "documents": [{
            "id": "gate-1",
            "fields": [{"name": "title", "field_type": "Text", "value": "checkout gate"}],
        }],
    })


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    parser.add_argument("--tenant", default=f"gate-{int(time.time())}",
                        help="a tenant id with no billing account yet")
    parser.add_argument("--namespace", default="gate")
    parser.add_argument("--wait-secs", type=int, default=900,
                        help="how long to wait for the checkout to complete")
    parser.add_argument("--refresh-secs", type=int, default=120,
                        help="how long to wait for pods to see the new plan "
                        "(at least KOSHA_BILLING_REFRESH_SECS)")
    args = parser.parse_args()
    host = os.environ.get("KOSHA_HOST", "")
    admin = os.environ.get("KOSHA_ADMIN_KEY", "")
    local = host.startswith(("http://localhost", "http://127.0.0.1"))
    if not (host.startswith("https://") or local) or not admin:
        return fail("set KOSHA_HOST (https://, or http://localhost) and KOSHA_ADMIN_KEY")

    status, body = call(host, admin, "POST", "/v1/admin/api-keys", {
        "tenant_id": args.tenant,
        "description": "saas_checkout_gate.py",
        "expires_in_secs": 86400,
    })
    key = isinstance(body, dict) and (body.get("api_key") or body.get("key"))
    if status not in (200, 201) or not key:
        return fail(f"creating a key for {args.tenant}: {status} {body}")
    step(1, f"tenant {args.tenant} has a key")

    status, body = call(host, key, "GET", "/v1/billing")
    if status != 200 or not isinstance(body, dict):
        return fail(f"GET /v1/billing: {status} {body}")
    unpaid, upgrade = body.get("plan"), body.get("upgrade_plan")
    if not upgrade:
        return fail(f"the catalog has no upgrade_plan: {body}")

    target_ns = args.namespace
    status, body = write(host, key, target_ns)
    reason = body.get("reason") if isinstance(body, dict) else None
    code = body.get("code") if isinstance(body, dict) else None
    if status == 402 and reason == "free_tier_exceeded":
        step(2, f"write refused on plan {unpaid!r}: 402 {reason}")
    elif status == 200:
        # Zero-card sandbox tier (#660): first write + search succeed, then
        # exceeding the sandbox namespace cap must be refused.
        s_status, s_body = call(host, key, "POST", f"/v1/namespaces/{target_ns}/search",
                                {"query_text": "checkout", "max_results": 1})
        if s_status != 200 or not (isinstance(s_body, dict) and s_body.get("results")):
            return fail(f"sandbox search failed on plan {unpaid!r}: {s_status} {s_body}")
        refused = False
        for i in range(2, 6):
            ns_i = f"{args.namespace}-{i}"
            w_status, w_body = write(host, key, ns_i)
            w_code = w_body.get("code") if isinstance(w_body, dict) else None
            if w_status == 403 and w_code == "namespace_quota_exceeded":
                target_ns = ns_i
                refused = True
                step(2, f"sandbox write+search ok on {unpaid!r}; namespace #{i} refused: 403 {w_code}")
                break
            if w_status != 200:
                return fail(f"unexpected refusal creating {ns_i} on {unpaid!r}: {w_status} {w_body}")
        if not refused:
            return fail(f"expected sandbox namespace cap on plan {unpaid!r}, but 5 namespaces succeeded")
    else:
        return fail(f"expected 200 (sandbox) or 402 free_tier_exceeded on plan {unpaid!r}, got {status} {code} {body}")

    status, body = call(host, key, "POST", "/v1/billing/checkout", {})
    url = isinstance(body, dict) and body.get("url")
    if status != 200 or not url:
        return fail(
            f"POST /v1/billing/checkout: {status} {body} "
            "(is KOSHA_BILLING_RETURN_URL set, and the provider stripe?)"
        )
    step(3, f"open and pay with a test card:\n    {url}")

    deadline = time.monotonic() + args.wait_secs
    while True:
        status, body = call(host, key, "GET", "/v1/billing")
        if (status == 200 and isinstance(body, dict) and body.get("plan") == upgrade
                and body.get("payment_method_on_file")):
            break
        if time.monotonic() > deadline:
            return fail(
                f"after {args.wait_secs}s the tenant is still on {body.get('plan')!r}: "
                "did the checkout.session.completed webhook reach the cell? "
                "(KOSHA_STRIPE_WEBHOOK_SECRET, the Stripe endpoint URL)"
            )
        time.sleep(5)
    step(4, f"tenant moved to {upgrade!r} with a card on file")

    deadline = time.monotonic() + args.refresh_secs
    while True:
        status, body = write(host, key, target_ns)
        if status == 200:
            break
        if time.monotonic() > deadline:
            return fail(f"write still refused after {args.refresh_secs}s: {status} {body}")
        time.sleep(5)
    call(host, key, "POST", f"/v1/namespaces/{target_ns}/flush", {})
    status, body = call(host, key, "POST", f"/v1/namespaces/{target_ns}/search",
                        {"query_text": "checkout", "max_results": 1})
    hits = body.get("results") if isinstance(body, dict) else None
    if status != 200 or not hits:
        return fail(f"search after the write: {status} {body}")
    step(5, f"post-upgrade write and search succeeded in {target_ns!r}")
    print(f"PASS: the Phase N gate holds on {host}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
