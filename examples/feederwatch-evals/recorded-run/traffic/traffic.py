#!/usr/bin/env python3
"""Send a morning's worth of FeederWatch traffic to the model server over REST.

A dashboard of seven tiles, opened 12 times; a state drill-down opened for five
states; and a handful of one-off questions. Every query is a plain REST query,
so the server's request log keeps its text and a replay can time it again.

  python3 traffic.py --port 4811
"""
import argparse, json, random, time, urllib.request

DASHBOARD = [
    "run: observations -> { group_by: season; aggregate: birds_counted, checklist_count, species_richness, site_count; order_by: season }",
    "run: observations -> { where: season = 2023; group_by: species.common_name; aggregate: birds_counted; limit: 10 }",
    "run: checklists -> { where: season = 2023; group_by: state_province; aggregate: checklist_count; limit: 15 }",
    "run: observations -> { where: season = 2023; group_by: state_province; aggregate: species_richness; limit: 15 }",
    "run: checklists -> { group_by: country; aggregate: checklist_count, avg_species_per_checklist }",
    "run: sites -> { group_by: season; aggregate: site_description_count, avg_feeders; order_by: season }",
    "run: sites -> { where: season = 2023; group_by: housing_density_label; aggregate: described_site_count }",
]
DRILL = "run: observations -> {{ where: state_province = '{s}', season = 2023; group_by: species.common_name; aggregate: birds_counted, checklist_count; limit: 10 }}"
STATES = ["US-NY", "CA-ON", "US-CA", "US-TX", "US-PA"]
ONE_OFF = [
    "run: observations -> { where: species.common_name = 'Northern Cardinal'; group_by: season; aggregate: checklist_count, birds_counted }",
    "run: observations -> { where: species.common_name = 'Blue Jay', season = 2022; group_by: state_province; aggregate: birds_counted; limit: 5 }",
    "run: checklists -> { where: season = 2023, species_on_checklist >= 20; aggregate: checklist_count }",
    "run: sites -> { where: season = 2023; group_by: has_cats; aggregate: described_site_count, avg_feeders }",
    "run: observations -> { group_by: country, season; aggregate: species_richness }",
]


def query(port: int, text: str) -> float:
    url = f"http://localhost:{port}/api/v0/environments/examples/packages/feederwatch/models/index.malloy/query"
    body = json.dumps({"query": text, "compactJson": True}).encode()
    t = time.monotonic()
    with urllib.request.urlopen(urllib.request.Request(url, data=body, headers={"content-type": "application/json"}), timeout=120) as r:
        r.read()
    return (time.monotonic() - t) * 1000


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--port", type=int, default=4811)
    ap.add_argument("--seed", type=int, default=7)
    a = ap.parse_args()
    rnd = random.Random(a.seed)
    plan = [q for _ in range(12) for q in DASHBOARD]
    plan += [DRILL.format(s=s) for s in STATES for _ in range(rnd.randint(2, 4))]
    plan += ONE_OFF
    rnd.shuffle(plan)
    total = 0.0
    for q in plan:
        total += query(a.port, q)
    print(f"{len(plan)} queries, {total / 1000:.1f} s in all")


if __name__ == "__main__":
    main()
