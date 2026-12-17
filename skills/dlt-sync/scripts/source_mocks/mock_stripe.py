"""Mock of Stripe's list API (charges, customers, balance_transactions).

Objects are computed on the fly from their index, so 1M rows cost no memory. `created` is
strictly decreasing with index (newest first) so a created[gte]/created[lt] filter and
`starting_after` are both O(1) index arithmetic.
"""
import argparse
import json
import random
import string
from dataclasses import dataclass
from typing import Callable

from .served import Served

END_TS = 1_767_225_600  # 2026-01-01T00:00:00Z
SPAN = 2 * 365 * 86400
B62 = string.digits + string.ascii_letters
IDX_OFF, IDX_LEN = 10, 5  # index component position inside the 24-char id body

FIRST = ["Olivia", "Liam", "Emma", "Noah", "Ava", "Elijah", "Sophia", "Lucas", "Mia", "Mason", "Isabella", "Ethan",
         "Amelia", "Logan", "Harper", "James", "Evelyn", "Aiden", "Priya", "Wei", "Mateo", "Yuki", "Fatima", "Jonas"]
LAST = ["Smith", "Johnson", "Garcia", "Brown", "Davis", "Miller", "Wilson", "Moore", "Taylor", "Anderson", "Thomas",
        "Jackson", "White", "Harris", "Martin", "Thompson", "Nguyen", "Patel", "Kim", "Rossi", "Schmidt", "Okafor"]
STREETS = ["Main St", "Oak Ave", "Maple Dr", "Cedar Ln", "Elm St", "Pine Rd", "Lakeview Blvd", "Sunset Way", "Hill St"]
CITIES = [("Austin", "TX"), ("Portland", "OR"), ("Denver", "CO"), ("Seattle", "WA"), ("Boston", "MA"),
          ("Chicago", "IL"), ("Atlanta", "GA"), ("Miami", "FL"), ("Phoenix", "AZ"), ("Columbus", "OH")]
DOMAINS = ["gmail.com", "outlook.com", "yahoo.com", "example.org", "proton.me", "icloud.com", "fastmail.com"]
BRANDS = ["visa", "mastercard", "amex", "discover", "jcb", "diners"]
FUNDING = ["credit", "debit", "prepaid"]
CHECKS = ["pass", "pass", "pass", "fail", "unavailable", "unchecked"]
STMT = ["ACME*ONLINE", "ACME SUBSCRIPTION", "ACME STORE", "ACME PRO"]
SKUS = ["basic", "pro", "team", "enterprise", "addon-seat", "addon-storage"]


def rb62(r: random.Random, n: int) -> str:
    return "".join(r.choices(B62, k=n))


def enc_idx(i: int) -> str:
    s = ""
    for _ in range(IDX_LEN):
        s = B62[i % 62] + s
        i //= 62
    return s


def dec_idx(s: str) -> int:
    n = 0
    for c in s:
        n = n * 62 + B62.index(c)
    return n


def make_id(prefix: str, i: int, r: random.Random) -> str:
    return f"{prefix}_{rb62(r, IDX_OFF)}{enc_idx(i)}{rb62(r, 24 - IDX_OFF - IDX_LEN)}"


def parse_id(prefix: str, s: str) -> int | None:
    if not s.startswith(prefix + "_") or len(s) != len(prefix) + 25:
        return None
    try:
        return dec_idx(s[len(prefix) + 1 + IDX_OFF: len(prefix) + 1 + IDX_OFF + IDX_LEN])
    except ValueError:
        return None


def person(r: random.Random):
    f, l = r.choice(FIRST), r.choice(LAST)
    email = f"{f}.{l}{r.randint(1, 9999)}@{r.choice(DOMAINS)}".lower()
    city, state = r.choice(CITIES)
    addr = {"city": city, "country": "US", "line1": f"{r.randint(1, 9999)} {r.choice(STREETS)}",
            "line2": r.choice([None, None, f"Apt {r.randint(1, 400)}"]),
            "postal_code": f"{r.randint(10000, 99999)}", "state": state}
    phone = r.choice([None, f"+1{r.randint(2000000000, 9999999999)}"])
    return f"{f} {l}", email, addr, phone


def charge(i: int, seed: int, ts: int, drift: str, drift_after: int) -> dict:
    r = random.Random(seed * 1_000_003 + i)
    name, email, addr, phone = person(r)
    amount = r.choice([r.randint(500, 5000), r.randint(500, 250000), r.randint(99, 999)])
    refunded = r.random() < 0.10
    refund_amt = amount if r.random() < 0.7 else r.randint(1, amount)
    cid = make_id("ch", i, r)
    failed = r.random() < 0.04
    brand = r.choice(BRANDS)
    risk = r.randint(0, 64)
    refunds_data = []
    if refunded:
        refunds_data = [{
            "id": "re_" + rb62(r, 24), "object": "refund", "amount": refund_amt, "balance_transaction": "txn_" + rb62(r, 24),
            "charge": cid, "created": ts + r.randint(3600, 86400 * 20), "currency": "usd", "metadata": {},
            "payment_intent": "pi_" + rb62(r, 24), "reason": r.choice([None, "requested_by_customer", "duplicate"]),
            "receipt_number": None, "source_transfer_reversal": None, "status": "succeeded", "transfer_reversal": None,
        }]
    obj = {
        "id": cid, "object": "charge", "amount": amount, "amount_captured": 0 if failed else amount,
        "amount_refunded": refund_amt if refunded else 0, "application": None, "application_fee": None,
        "application_fee_amount": None, "balance_transaction": None if failed else "txn_" + rb62(r, 24),
        "billing_details": {"address": addr, "email": email, "name": name, "phone": phone},
        "calculated_statement_descriptor": r.choice(STMT), "captured": not failed, "created": ts, "currency": "usd",
        "customer": "cus_" + rb62(r, 14), "description": r.choice([None, f"Order #{r.randint(1000, 999999)}", "Subscription creation"]),
        "destination": None, "dispute": None, "disputed": False,
        "failure_balance_transaction": None,
        "failure_code": "card_declined" if failed else None,
        "failure_message": "Your card was declined." if failed else None,
        "fraud_details": {}, "invoice": r.choice([None, "in_" + rb62(r, 24)]), "livemode": False,
        "metadata": {"order_id": str(r.randint(10**6, 10**9)), "sku": f"{r.choice(SKUS)}-{rb62(r, 6)}",
                     "checkout_session": "cs_live_" + rb62(r, 58)},
        "on_behalf_of": None, "order": None,
        "outcome": {"network_status": "declined_by_network" if failed else "approved_by_network",
                    "reason": "generic_decline" if failed else None,
                    "risk_level": r.choice(["normal", "normal", "elevated", "highest"]) if not failed else "normal",
                    "risk_score": risk,
                    "seller_message": "The bank did not return any further details with this decline." if failed else "Payment complete.",
                    "type": "issuer_declined" if failed else "authorized"},
        "paid": not failed, "payment_intent": "pi_" + rb62(r, 24), "payment_method": "pm_" + rb62(r, 24),
        "payment_method_details": {
            "card": {"brand": brand,
                     "checks": {"address_line1_check": r.choice(CHECKS), "address_postal_code_check": r.choice(CHECKS),
                                "cvc_check": r.choice(CHECKS)},
                     "country": r.choice(["US", "US", "US", "CA", "GB", "DE"]), "exp_month": r.randint(1, 12),
                     "exp_year": r.randint(2026, 2031), "fingerprint": rb62(r, 16), "funding": r.choice(FUNDING),
                     "installments": None, "network_transaction_id": rb62(r, 15), "last4": f"{r.randint(0, 9999):04d}", "mandate": None, "network": brand,
                     "three_d_secure": r.choice([None, None, {"result": "authenticated", "version": "2.2.0"}]),
                     "wallet": r.choice([None, None, None, {"type": "apple_pay", "dynamic_last4": f"{r.randint(0, 9999):04d}"}])},
            "type": "card"},
        "receipt_email": r.choice([None, email]), "receipt_number": r.choice([None, f"{r.randint(1000, 9999)}-{r.randint(1000, 9999)}"]),
        "receipt_url": "https://pay.stripe.com/receipts/payment/" + rb62(r, 150) + "?s=ap",
        "refunded": refunded and refund_amt == amount,
        "refunds": {"object": "list", "data": refunds_data, "has_more": False, "total_count": len(refunds_data),
                    "url": f"/v1/charges/{cid}/refunds"},
        "review": None, "shipping": r.choice([None, {"address": addr, "carrier": None, "name": name, "phone": phone, "tracking_number": None}]),
        "source": None, "source_transfer": None, "statement_descriptor": None, "statement_descriptor_suffix": None,
        "status": "failed" if failed else "succeeded", "transfer_data": None, "transfer_group": None,
    }
    if drift == "noncoercible" and i >= drift_after:
        obj["amount"] = f"abc-{r.randint(100, 999)}"
    elif drift == "newfield" and i >= drift_after:
        obj["spike_new_field"] = rb62(r, 12)
        obj["metadata"]["spike_new_key"] = rb62(r, 8)
    return obj


def customer(i: int, seed: int, ts: int, *_) -> dict:
    r = random.Random(seed * 7_000_003 + i)
    name, email, addr, phone = person(r)
    return {
        "id": make_id("cus", i, r), "object": "customer", "address": addr, "balance": r.choice([0, 0, 0, r.randint(-5000, 5000)]),
        "created": ts, "currency": "usd", "default_source": None, "delinquent": r.random() < 0.03,
        "description": r.choice([None, f"Customer {rb62(r, 8)}"]), "discount": None, "email": email,
        "invoice_prefix": rb62(r, 8).upper(),
        "invoice_settings": {"custom_fields": None, "default_payment_method": r.choice([None, "pm_" + rb62(r, 24)]),
                             "footer": None, "rendering_options": None},
        "livemode": False, "metadata": {"user_id": str(r.randint(10**5, 10**8)), "plan": r.choice(SKUS)},
        "name": name, "next_invoice_sequence": r.randint(1, 60), "phone": phone, "preferred_locales": [],
        "shipping": None, "tax_exempt": "none", "test_clock": None,
    }


def balance_txn(i: int, seed: int, ts: int, *_) -> dict:
    r = random.Random(seed * 13_000_003 + i)
    amount = r.randint(500, 250000)
    fee = int(amount * 0.029) + 30
    typ = r.choice(["charge", "charge", "charge", "refund", "payout", "adjustment"])
    return {
        "id": make_id("txn", i, r), "object": "balance_transaction", "amount": amount, "available_on": ts + 86400 * 2,
        "created": ts, "currency": "usd", "description": r.choice([None, f"Order #{r.randint(1000, 999999)}"]),
        "exchange_rate": None, "fee": fee,
        "fee_details": [{"amount": fee, "application": None, "currency": "usd", "description": "Stripe processing fees", "type": "stripe_fee"}],
        "net": amount - fee, "reporting_category": typ, "source": "ch_" + rb62(r, 24), "status": r.choice(["available", "pending"]),
        "type": typ,
    }


class BadRequest(Exception):
    pass


@dataclass
class Kind:
    prefix: str
    path: str
    n: int
    gen: Callable


class State:
    def __init__(self, args):
        self.args = args
        self.kinds = {
            "/v1/charges": Kind("ch", "/v1/charges", args.charges, charge),
            "/v1/customers": Kind("cus", "/v1/customers", args.customers, customer),
            "/v1/balance_transactions": Kind("txn", "/v1/balance_transactions", args.balance_transactions, balance_txn),
        }
        self.requests = 0
        self.by_path: dict[str, int] = {}
        self.last_query = None

    def step(self, k: Kind) -> int:
        return max(1, SPAN // max(k.n, 1))

    def ts(self, k: Kind, i: int) -> int:
        return END_TS - i * self.step(k)

    def obj(self, k: Kind, i: int) -> dict:
        made = k.gen(i, self.args.seed, self.ts(k, i), self.args.drift, self.args.drift_after)
        return {**made, **self.args.edits.get(i, {})} if k.prefix == "ch" else made


def build_page(st: State, k: Kind, q) -> dict:
    n = k.n
    step = st.step(k)
    lo, hi = 0, n  # half-open index range [lo, hi)
    # created = END - i*step; gte a -> i <= (END-a)//step; lt b -> i >= (END-b)//step + 1
    for key, val in q.items():
        if not key.startswith("created["):
            continue
        d = END_TS - int(val)  # created = END - i*step; Python floor division is correct for negatives
        op = key[len("created["):-1]
        if op == "gte":
            hi = min(hi, d // step + 1)
        elif op == "gt":
            hi = min(hi, (d - 1) // step + 1)
        elif op == "lt":
            lo = max(lo, d // step + 1)
        elif op == "lte":
            lo = max(lo, -(-d // step))
    hi = max(hi, 0)
    lo = max(lo, 0)
    sa = q.get("starting_after")
    if sa:
        idx = parse_id(k.prefix, sa)
        if idx is None:
            raise BadRequest(f"No such starting_after: {sa}")
        lo = max(lo, idx + 1)
    limit = min(max(int(q.get("limit", 10)), 1), 100)
    end = min(lo + limit, hi)
    data = [st.obj(k, i) for i in range(lo, end)] if lo < hi else []
    return {"object": "list", "url": k.path, "has_more": end < hi, "data": data}


def stripe_args(**overrides: object) -> argparse.Namespace:
    # `edits` maps a charge's index to the fields it carries instead of the generated ones (never `id` or `created`, which the paging reads).
    values = dict(charges=1_000, customers=100, balance_transactions=100, seed=1, drift="none", drift_after=0, edits={})
    return argparse.Namespace(**{**values, **overrides})


def serve(args: argparse.Namespace | None = None) -> Served:
    st = State(args or stripe_args())

    def reply(status: int, body: object) -> tuple[int, dict[str, str], bytes]:
        return status, {"Request-Id": "req_mock"}, json.dumps(body).encode()

    def respond(path: str, query: dict[str, str], headers: dict[str, str]) -> tuple[int, dict[str, str], bytes]:
        if path == "/__stats":
            return reply(200, {"requests": st.requests, "by_path": st.by_path, "last_query": st.last_query})
        if not headers.get("Authorization", "").startswith("Bearer "):
            return reply(401, {"error": {"type": "invalid_request_error", "message": "No API key provided."}})
        if path not in st.kinds:
            return reply(404, {"error": {"message": f"Unrecognized request URL: {path}"}})
        st.requests += 1
        st.by_path[path] = st.by_path.get(path, 0) + 1
        st.last_query = query
        try:
            return reply(200, build_page(st, st.kinds[path], query))
        except BadRequest as error:
            return reply(400, {"error": {"message": str(error)}})

    return Served(respond)
