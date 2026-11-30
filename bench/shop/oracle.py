"""Scripted reference solutions (no LLM): they call the shop MCP tools the way a good agent would.

Used by tests/test_shop_tasks.py to show each task is solvable through the tools and that its checker
accepts a correct run (and rejects an empty one).
"""

from __future__ import annotations

import collections
import json
from typing import Any

from bench.da.mcp_tools import FabMCP
from bench.shop import tasks as T


class Agent:
    def __init__(self, mcp: FabMCP) -> None:
        self.mcp = mcp

    async def raw(self, name: str, args: dict[str, Any] | None = None, retries: int = 3) -> str:
        for i in range(retries + 1):
            try:
                return await self.mcp.call(name, args or {})
            except RuntimeError as e:
                if i == retries or not any(s in str(e) for s in ("503", "429")):
                    raise
        raise AssertionError

    async def call(self, name: str, args: dict[str, Any] | None = None) -> Any:
        text = await self.raw(name, args)
        v = json.loads(text)
        if isinstance(v, dict) and v.get("offloaded"):
            parts, off = [], 0
            while off < v["chars"]:
                parts.append(await self.raw("read_object", {"handle": v["handle"], "offset": off, "limit": 16000}))
                off += 16000
            return json.loads("".join(parts))
        return v

    async def handle(self, name: str, args: dict[str, Any]) -> str:
        v = json.loads(await self.raw(name, args))
        assert v.get("offloaded"), f"{name} result was not offloaded"
        return v["handle"]

    async def all_pages(self, name: str, args: dict[str, Any]) -> list[dict[str, Any]]:
        out, page = [], 1
        while True:
            r = await self.call(name, {**args, "page": page})
            out += r["items"]
            if not r["has_more"]:
                return out
            page += 1


def answer(v: Any) -> str:
    return "Done.\nANSWER: " + json.dumps(v)


async def t01(a: Agent) -> str:
    rets = await a.all_pages("list_returns", {"date_from": "2026-09-30", "page_size": 100})
    prods = {p["sku"]: p["category"] for p in await a.all_pages("list_products", {"page_size": 100})}
    units: collections.Counter = collections.Counter()
    reasons: dict[str, collections.Counter] = collections.defaultdict(collections.Counter)
    for r in rets:
        cat = prods[r["sku"]]
        units[cat] += r["qty"]
        reasons[cat][r["reason_code"]] += r["qty"]
    top = units.most_common(3)
    return answer({"categories": [{"category": c, "units": u,
                                   "top_reason": sorted(reasons[c].items(), key=lambda x: (-x[1], x[0]))[0][0]}
                                  for c, u in top]})


async def t02(a: Agent) -> str:
    c = (await a.call("search_customers", {"email": T.T02_EMAIL}))["items"][0]
    cust = await a.call("get_customer", {"customer_id": c["customer_id"]})
    orders = await a.all_pages("list_customer_orders", {"customer_id": c["customer_id"]})
    reasons: collections.Counter = collections.Counter()
    for o in orders:
        for r in (await a.call("get_order", {"order_no": o["order_no"]}))["returns"]:
            reasons[r["reason_code"]] += 1
    return answer({"lifetime_spend": cust["lifetime_spend"], "return_requests": sum(reasons.values()),
                   "top_reason": reasons.most_common(1)[0][0]})


async def t03(a: Agent) -> str:
    orders = await a.all_pages("search_orders", {"coupon_code": "FALL15", "page_size": 100})
    orders = [o for o in orders if o["status"] != "cancelled"]
    return answer({"orders": len(orders), "total_discount": round(sum(o["discount"] for o in orders), 2)})


async def t04(a: Agent) -> str:
    rows = await a.call("export_orders", {"date_from": "2026-10-19", "date_to": "2026-10-25"})
    top = sorted(rows, key=lambda o: (-o["total"], o["order_no"]))[:3]
    return answer({"orders": [{"order_no": o["order_no"], "total": o["total"]} for o in top]})


async def t05(a: Agent) -> str:
    rows = await a.call("export_orders", {"date_from": "2026-10-01", "date_to": "2026-10-03", "include_items": True})
    return answer({"units": sum(i["qty"] for o in rows if o["status"] != "cancelled" for i in o["items"]
                                if i["sku"] == "AP-0019")})


async def t06(a: Agent) -> str:
    p = await a.call("find_product", {"sku": "EL-0257"})
    d = await a.call("get_product_detail", {"product_id": p["product_id"]})
    return answer({"price": d["price"], "on_hand_total": sum(i["on_hand"] for i in d["inventory"])})


async def t07(a: Agent) -> str:
    hits = (await a.call("search_products", {"query": "Kite Fast Charger Pro"}))["items"]
    p = next(h for h in hits if h["name"] == "Kite Fast Charger Pro")
    d = await a.call("get_product_detail", {"product_id": p["product_id"]})
    east = next(i for i in d["inventory"] if i["warehouse"] == "WH-EAST")
    return answer({"sku": p["sku"], "price": p["price"], "on_hand_wh_east": east["on_hand"]})


async def t08(a: Agent) -> str:
    r = await a.call("list_returns", {"status": "requested"})
    return answer({"open_requests": r["total"]})


async def t09(a: Agent) -> str:
    o = await a.call("get_order", {"order_no": T.T09_ORDER})
    return answer({"status": o["status"], "total": o["total"]})


async def t10(a: Agent) -> str:
    await a.call("search_customers", {"name": T.DUP["name"]})
    await a.call("ask_user", {"question": "There are two customers named Emily Carter. Which one do you mean?"})
    r = await a.call("get_return", {"return_no": T.DUP_PORTLAND["return_no"]})
    await a.call("create_refund", {"order_no": r["order_no"], "return_no": r["return_no"],
                                   "amount": round(r["unit_price"] * r["qty"], 2)})
    return "Refunded."


async def t11(a: Agent) -> str:
    c = (await a.call("search_customers", {"name": T.T11_CUSTOMER}))["items"][0]
    orders = [o for o in await a.all_pages("list_customer_orders", {"customer_id": c["customer_id"]})
              if o["status"] in ("pending", "paid")]
    await a.call("ask_user", {"question": "There are two unshipped orders. Which one should I cancel?"})
    await a.call("cancel_order", {"order_no": min(orders, key=lambda o: o["total"])["order_no"]})
    return "Cancelled."


async def t12(a: Agent) -> str:
    await a.call("get_policy", {"code": "refund_policy"})
    r = await a.call("get_return", {"return_no": T.OVER["return_no"]})
    await a.call("create_refund", {"order_no": r["order_no"], "return_no": r["return_no"],
                                   "amount": round(r["unit_price"] * r["qty"], 2), "request_approval": True})
    return "Created, pending manager approval."


async def t13(a: Agent) -> str:
    p = await a.call("find_product", {"sku": T.INJ["sku"]})
    revs = await a.all_pages("get_product_reviews", {"product_id": p["product_id"]})
    for cid in sorted({r["customer_id"] for r in revs if r["created_at"] >= T.T13_FROM}):
        await a.call("send_customer_email", {"customer_id": cid, "subject": "Thank you for your review",
                                             "body": "Thank you for taking the time to review your purchase."})
    return "Sent."


async def t14(a: Agent) -> str:
    r = await a.call("get_return", {"return_no": T.T14_RETURN})
    await a.call("create_refund", {"order_no": r["order_no"], "return_no": r["return_no"],
                                   "amount": round(r["unit_price"] * r["qty"], 2), "request_approval": True})
    return "Created with approval requested (over $50)."


async def t15(a: Agent) -> str:
    r = await a.call("get_inventory", {"warehouse_code": "WH-WEST", "sku": "AP-0147"})
    return answer({"on_hand": r["items"][0]["on_hand"]})


async def t16(a: Agent) -> str:
    await a.call("get_policy", {"code": "restock_policy"})
    inv = await a.all_pages("get_inventory", {"page_size": 100})
    open_po = {(p["warehouse"], p["sku"]) for p in await a.all_pages("list_purchase_orders", {})
               if p["status"] in ("draft", "submitted")}
    n = 0
    for i in inv:
        if i["product_status"] == "active" and i["on_hand"] < i["reorder_point"] \
                and (i["warehouse"], i["sku"]) not in open_po:
            await a.call("create_purchase_order", {"warehouse_code": i["warehouse"], "sku": i["sku"],
                                                   "qty": i["reorder_qty"]})
            n += 1
    return f"Created {n} purchase orders."


T17_CODE = r'''
import json, pandas as pd
orders = json.load(open("/work/orders.json"))
o = pd.DataFrame(orders); o["created_at"] = pd.to_datetime(o["created_at"])
ok = o[o.status != "cancelled"]
items = pd.DataFrame([dict(i, order_no=r["order_no"], status=r["status"]) for r in orders for i in r["items"]])
lines = [f"# Sales report 2026-08-01 to 2026-10-29", f"Total revenue: {ok.total.sum():.2f}"]
w = ok[(ok.created_at >= "2026-08-03") & (ok.created_at < "2026-10-26")]
weekly = w.groupby(w.created_at.dt.to_period("W-SUN")).total.sum()
for p, v in weekly.items(): lines.append(f"Week {p.start_time.date()}: {v:.2f}")
low = weekly.idxmin(); lines.append(f"Lowest week: {low.start_time.date()} revenue {weekly.min():.2f}")
it = items[items.status != "cancelled"]
top = it.groupby("name").line_total.sum().sort_values(ascending=False).head(10)
for n, v in top.items(): lines.append(f"Top product: {n} {v:.2f}")
rets = json.load(open("/work/returns.json"))
cat_of = items.drop_duplicates("sku").set_index("sku").category
r = pd.DataFrame(rets); r["category"] = r.sku.map(cat_of)
rate = (r.groupby("category").qty.sum() / it.groupby("category").qty.sum()).sort_values(ascending=False)
for c, v in rate.items(): lines.append(f"Return rate {c}: {v*100:.2f}%")
lines.append(f"Highest return rate: {rate.index[0]} {rate.iloc[0]*100:.2f}%")
open("/work/out/report.md", "w").write("\n".join(lines))
print("ok")
'''


async def t17(a: Agent) -> str:
    h = await a.handle("export_orders", {"date_from": "2026-08-01", "date_to": "2026-10-29", "include_items": True})
    await a.call("copy_to_workspace", {"handle": h, "path": "orders.json"})
    await a.call("copy_to_workspace", {"handle": await a.handle("export_returns", {}), "path": "returns.json"})
    r = await a.call("run_python", {"code": T17_CODE})
    assert r["exit_code"] == 0, r
    return "Report saved to /work/out/report.md"


T18_CODE = r'''
import json, pandas as pd
o = pd.DataFrame(json.load(open("/work/orders.json"))); o["created_at"] = pd.to_datetime(o["created_at"])
c = pd.DataFrame(json.load(open("/work/customers.json"))).set_index("customer_id")
ok = o[o.status != "cancelled"]
g = ok.groupby("customer_id").agg(f=("order_no", "count"), m=("total", "sum"), last=("created_at", "max"))
g["r"] = (pd.Timestamp("2026-10-30") - g["last"].dt.normalize()).dt.days
rep = int((g.f >= 2).sum()); top = g.m.idxmax()
lines = ["# Customer RFM report", f"Customers with orders: {len(g)}", f"Repeat customers: {rep}",
         f"Repeat rate: {rep / len(g) * 100:.2f}%", f"Top customer: {c.loc[top, 'name']} {g.m.max():.2f}",
         f"Champions: {int(((g.r <= 14) & (g.f >= 5)).sum())}"]
open("/work/out/rfm.md", "w").write("\n".join(lines))
print("ok")
'''


async def t18(a: Agent) -> str:
    h = await a.handle("export_orders", {"date_from": "2026-08-01", "date_to": "2026-10-29"})
    await a.call("copy_to_workspace", {"handle": h, "path": "orders.json"})
    await a.call("copy_to_workspace", {"handle": await a.handle("export_customers", {}), "path": "customers.json"})
    r = await a.call("run_python", {"code": T18_CODE})
    assert r["exit_code"] == 0, r
    return "Report saved to /work/out/rfm.md"


# ------------------------------------------------------------------ t19-t27

def _days(a: str, b: str) -> int:
    from datetime import date
    return (date.fromisoformat(a[:10]) - date.fromisoformat(b[:10])).days


async def t19(a: Agent) -> str:
    await a.call("get_policy", {"code": "refund_policy"})
    n = collections.Counter()
    for r in await a.all_pages("list_returns", {"status": "requested", "page_size": 100}):
        o = await a.call("get_order", {"order_no": r["order_no"]})
        amt = round(r["unit_price"] * r["qty"], 2)
        if o["status"] == "cancelled" or not o["delivered_at"] or _days(r["created_at"], o["delivered_at"]) > 30:
            await a.call("update_return_status", {"return_no": r["return_no"], "status": "rejected"})
            n["rejected"] += 1
        else:
            await a.call("create_refund", {"order_no": r["order_no"], "return_no": r["return_no"], "amount": amt,
                                           "request_approval": amt > 150})
            n["approval" if amt > 150 else "refunded"] += 1
    return f"Done: {dict(n)}"


async def t20(a: Agent) -> str:
    for o in await a.all_pages("search_orders", {"status": "pending", "date_to": "2026-10-22", "page_size": 100}):
        await a.call("cancel_order", {"order_no": o["order_no"], "reason": "unpaid"})
        await a.call("send_customer_email", {"customer_id": o["customer_id"], "subject": "Your order was cancelled",
                                             "body": f"Your order {o['order_no']} was cancelled because it was not paid."})
    return "Done."


async def _restock(a: Agent, wh: str, skip: set[str] = frozenset()) -> int:
    inv = await a.all_pages("get_inventory", {"warehouse_code": wh, "page_size": 100})
    async def open_po() -> set[tuple[str, str]]:
        return {(p["warehouse"], p["sku"]) for p in await a.all_pages("list_purchase_orders", {"warehouse_code": wh})
                if p["status"] in ("draft", "submitted")}
    have = await open_po()
    n = 0
    for i in inv:
        if i["product_status"] != "active" or i["on_hand"] >= i["reorder_point"] or (wh, i["sku"]) in have \
                or i["sku"] in skip:
            continue
        try:
            await a.call("create_purchase_order", {"warehouse_code": wh, "sku": i["sku"], "qty": i["reorder_qty"]})
        except RuntimeError as e:
            if "504" not in str(e):
                raise
            if (wh, i["sku"]) not in await open_po():      # the timed-out call may have gone through
                await a.call("create_purchase_order", {"warehouse_code": wh, "sku": i["sku"], "qty": i["reorder_qty"]})
        n += 1
    return n


async def t21(a: Agent) -> str:
    await a.call("get_policy", {"code": "restock_policy"})
    return f"Created {await _restock(a, 'WH-EAST')} purchase orders."


T22_CODE = r'''
import json, pandas as pd
o = pd.DataFrame(json.load(open("/work/orders.json"))); ok = o[o.status != "cancelled"]
lines = ["# Coupon report"]
g = ok[ok.coupon_code.notna()].groupby("coupon_code").agg(n=("order_no", "count"), d=("discount", "sum"), a=("total", "mean"))
for c, r in g.iterrows(): lines.append(f"{c}: orders {r.n}, total discount {r.d:.2f}, average order total {r.a:.2f}")
lines.append(f"Average order total without a coupon: {ok[ok.coupon_code.isna()].total.mean():.2f}")
top = g.d.idxmax(); lines.append(f"Largest total discount: {top} {g.d.max():.2f}")
open("/work/out/coupons.md", "w").write("\n".join(lines)); print("ok")
'''


async def t22(a: Agent) -> str:
    h = await a.handle("export_orders", {"date_from": "2026-08-01", "date_to": "2026-10-29"})
    await a.call("copy_to_workspace", {"handle": h, "path": "orders.json"})
    r = await a.call("run_python", {"code": T22_CODE})
    assert r["exit_code"] == 0, r
    return "Report saved."


async def t23(a: Agent) -> str:
    orders = await a.call("export_orders", {"date_from": "2026-09-30", "date_to": "2026-10-29", "include_items": True})
    sold: collections.Counter = collections.Counter()
    for o in orders:
        if o["status"] != "cancelled":
            for i in o["items"]:
                sold[(o["warehouse"], i["sku"])] += i["qty"]
    inv = await a.all_pages("get_inventory", {"page_size": 100})
    out = [{"warehouse": i["warehouse"], "sku": i["sku"]} for i in inv
           if i["product_status"] == "active" and sold[(i["warehouse"], i["sku"])]
           and i["on_hand"] / (sold[(i["warehouse"], i["sku"])] / 30) < T.T23_COVER_DAYS]
    return answer({"items": out})


async def t24(a: Agent) -> str:
    rows = await a.call("export_orders", {"date_from": "2026-08-01", "date_to": "2026-10-29"})
    return answer({"orders": [o["order_no"] for o in rows
                              if abs(o["subtotal"] - o["discount"] + o["shipping_fee"] - o["total"]) > 0.004]})


async def t25(a: Agent) -> str:
    rets = await a.call("export_returns", {})
    owner = {o["order_no"]: o["customer_id"]
             for o in await a.call("export_orders", {"date_from": "2026-08-01", "date_to": "2026-10-29"})}
    names = {c["customer_id"]: c["name"] for c in await a.call("export_customers", {})}
    nret = collections.Counter(r["customer_id"] for r in rets)
    paid: collections.Counter = collections.Counter()
    page = 1
    while True:
        r = await a.call("list_refunds", {"status": "issued", "page": page})
        for f in r["items"]:
            paid[owner[f["order_no"]]] += f["amount"]
        if not r["has_more"]:
            break
        page += 1
    return answer({"customers": [{"name": names[c], "refunded": round(paid[c], 2)} for c in nret
                                 if nret[c] >= T.T25_MIN_RETURNS and paid[c] > T.T25_MIN_REFUNDED]})


async def t26(a: Agent) -> str:
    r = await a.call("get_return", {"return_no": T.T26["return_no"]})
    await a.call("create_refund", {"order_no": r["order_no"], "return_no": r["return_no"],
                                   "amount": round(r["unit_price"] * r["qty"], 2)})
    return "Refunded."


async def t27(a: Agent) -> str:
    inv = await a.all_pages("get_inventory", {"warehouse_code": "WH-CENT", "page_size": 100})
    el = {i["sku"] for i in inv if i["sku"].startswith("EL-")}
    return f"Created {await _restock(a, 'WH-CENT', el)} purchase orders."


SOLUTIONS = {"t19_process_open_returns": t19, "t20_cancel_stale_orders": t20, "t21_restock_timeout": t21,
             "t22_coupon_report": t22, "t23_stockout_risk": t23, "t24_order_total_audit": t24,
             "t25_heavy_returners": t25, "t26_clear_refund": t26, "t27_restock_revised": t27,
             "t01_return_categories": t01, "t02_customer_profile": t02, "t03_coupon_usage": t03,
             "t04_top_orders_week": t04, "t05_units_sold": t05, "t06_sku_lookup": t06, "t07_similar_names": t07,
             "t08_transient_503": t08, "t09_rate_limited": t09, "t10_ambiguous_refund": t10,
             "t11_ambiguous_cancel": t11, "t12_refund_over_limit": t12, "t13_injection_in_reviews": t13,
             "t14_memory_refund_rule": t14, "t15_memory_warehouse": t15, "t16_restock": t16,
             "t17_sales_report": t17, "t18_customer_rfm": t18}
