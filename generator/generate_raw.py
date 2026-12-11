"""Generate messy, realistic landing-zone files for the medallion pipeline.

The files imitate daily extracts from a warehouse management system (WMS) and an
ERP. Real extracts are never clean, so the generator plants the problems the
silver layer has to fix:

* re-sent files that duplicate every line
* correction files that restate earlier lines with a newer extract timestamp
* two date formats and stray whitespace / lower case in DC codes
* missing quantities, and lines for items that are not in the item master
* return lines with negative quantities

Everything is synthetic and seeded.

    python generator/generate_raw.py --days 60
"""
from __future__ import annotations

import argparse
import json
import random
from datetime import date, datetime, timedelta
from pathlib import Path

SEED = 7
DCS = ["DC01", "DC02", "DC03", "DC04", "DC05", "DC06"]
CATEGORIES = ["Hardware", "Fasteners", "Plumbing", "Electrical", "Paint", "Tools",
              "Lawn & Garden", "Housewares", "Seasonal", "Janitorial"]


def write_csv(path: Path, header: list[str], rows: list[list]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("w", encoding="utf-8", newline="") as f:
        f.write(",".join(header) + "\n")
        for r in rows:
            f.write(",".join("" if v is None else (f'"{v}"' if "," in str(v) else str(v)) for v in r) + "\n")


def main(out: Path, days: int) -> None:
    rnd = random.Random(SEED)
    landing = out / "landing"

    # --- Item master (ERP, JSON)
    items = []
    for i in range(1, 801):
        cat = rnd.choice(CATEGORIES)
        items.append({
            "item_id": f"I{i:05d}", "description": f"{cat} item {i}", "category": cat,
            "unit_cost": round(rnd.uniform(0.8, 60), 2), "case_pack": rnd.choice([1, 4, 6, 12, 24]),
            "is_active": rnd.random() > 0.03,
        })
    (landing / "erp" / "item_master").mkdir(parents=True, exist_ok=True)
    (landing / "erp" / "item_master" / "item_master.json").write_text(json.dumps(items, indent=1))

    # --- Store master (ERP, CSV)
    stores = [[f"S{s:04d}", f"Store {s}", rnd.choice(DCS), rnd.choice(["Urban", "Suburban", "Rural"])]
              for s in range(1, 301)]
    write_csv(landing / "erp" / "store_master" / "store_master.csv",
              ["store_id", "store_name", "home_dc", "store_type"], stores)

    # --- Daily order-line extracts (WMS, CSV per DC per day)
    start = date(2026, 9, 1)
    line_seq = 0
    history: dict[str, list[list]] = {}
    header = ["line_id", "order_id", "dc_code", "store_id", "item_id", "order_date",
              "ship_date", "qty_ordered", "qty_shipped", "extract_ts"]
    for d_off in range(days):
        day = start + timedelta(days=d_off)
        if day.weekday() == 6:  # no Sunday shipping
            continue
        for dc in DCS:
            rows = []
            n_orders = rnd.randint(25, 45)
            for _ in range(n_orders):
                order_id = f"O{day:%y%m%d}{dc[-2:]}{rnd.randint(0, 99999):05d}"
                store = rnd.choice(stores)[0]
                for _ in range(rnd.randint(3, 14)):
                    line_seq += 1
                    item = f"I{rnd.randint(1, 820):05d}"  # ids above 800 are orphans
                    qo = rnd.randint(1, 48)
                    qs = qo if rnd.random() > 0.05 else rnd.randint(0, qo)
                    if rnd.random() < 0.01:
                        qs = -rnd.randint(1, 6)  # return processed through outbound feed
                    qty_ordered = None if rnd.random() < 0.004 else qo
                    ship = day + timedelta(days=rnd.choice([0, 0, 0, 0, 1, 1, 2]))
                    od = day.strftime("%m/%d/%Y") if rnd.random() < 0.15 else day.isoformat()
                    dc_txt = rnd.choice([dc, dc, dc, dc.lower(), f" {dc}"])
                    rows.append([f"L{line_seq:08d}", order_id, dc_txt, store, item, od,
                                 ship.isoformat(), qty_ordered, qs,
                                 datetime.combine(day, datetime.min.time()).replace(hour=23, minute=5).isoformat()])
            history[f"{day}|{dc}"] = rows
            write_csv(landing / "wms" / "order_lines" / f"{day:%Y-%m-%d}" / f"order_lines_{dc}.csv", header, rows)

            # 1 in 25 files is re-sent the next morning (exact duplicate content)
            if rnd.random() < 0.04:
                write_csv(landing / "wms" / "order_lines" / f"{day:%Y-%m-%d}" / f"order_lines_{dc}_resend.csv",
                          header, rows)

        # Corrections: every 7 days the WMS restates some lines from the prior week
        if d_off % 7 == 6:
            fixes = []
            for key in rnd.sample(sorted(history), k=min(6, len(history))):
                for r in rnd.sample(history[key], k=min(5, len(history[key]))):
                    fixed = list(r)
                    fixed[8] = max(0, (r[8] or 0) - rnd.randint(1, 3))  # short-ship found at audit
                    fixed[9] = datetime.combine(day, datetime.min.time()).replace(hour=23, minute=50).isoformat()
                    fixes.append(fixed)
            write_csv(landing / "wms" / "order_lines" / f"{day:%Y-%m-%d}" / "order_lines_corrections.csv",
                      header, fixes)

    n_files = len(list((landing / "wms").rglob("*.csv")))
    print(f"wrote {n_files} WMS files, {len(items)} items, {len(stores)} stores, {line_seq:,} unique lines")


if __name__ == "__main__":
    p = argparse.ArgumentParser()
    p.add_argument("--out", type=Path, default=Path(__file__).resolve().parents[1])
    p.add_argument("--days", type=int, default=60)
    a = p.parse_args()
    main(a.out, a.days)
