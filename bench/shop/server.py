"""E-commerce MCP server for the harness intelligence benchmark (one process per run).

Each run gets its own process, database copy (bench/shop/clone.py), workspace and sandbox container,
so concurrent runs never share state. Config: a JSON file (see RunConfig) passed with --config.

Every tool result is JSON text. Results over 4,000 tokens (16,000 chars) are stored in MinIO by the
same Offloader the persistence benchmark used; the model gets a handle and reads it back with
read_object, or copies it into the sandbox workspace with copy_to_workspace.

Faults (per run): {"tool": name, "times": k, "error": text} makes the first k calls of that tool fail.
ask_user: answered from the task's script (first regex rule that matches, else the default reply).
Call log: one JSON line per tool call (log_path).

    uv run python -m bench.shop.server --config run.json --port 18090
"""

from __future__ import annotations

import argparse
import asyncio
import re
import threading
import time
from dataclasses import dataclass, field
from datetime import date, datetime, timedelta
from decimal import Decimal
from pathlib import Path
from typing import Any, Callable

import orjson
import uvicorn
from mcp.server.mcpserver import MCPServer
from mcp.server.mcpserver.exceptions import ToolError
from starlette.requests import Request
from starlette.responses import JSONResponse, Response

from bench.common.offload import READ_LIMIT_DEFAULT, Offloader
from bench.common.offload import read_object as _read_object
from bench.mariadb import conn
from bench.shop.data import TODAY

PAGE_SIZE, PAGE_MAX = 50, 100
AGENT = "agent"


@dataclass
class RunConfig:
    run_id: str
    database: str
    log_path: str
    workdir: str = ""
    faults: list[dict[str, Any]] = field(default_factory=list)
    ask_user: dict[str, Any] = field(default_factory=dict)
    sandbox: bool = False

    @classmethod
    def load(cls, path: str) -> RunConfig:
        return cls(**orjson.loads(Path(path).read_bytes()))


class State:
    def __init__(self, cfg: RunConfig) -> None:
        self.cfg = cfg
        self.lock = threading.Lock()
        # refund_no / po_no are numbered from COUNT(*): serialize those inserts, or parallel tool calls
        # (DA, ADK, OAI issue them) collide on the same number (found 2026-11-29)
        self.number_lock = threading.Lock()
        self.seq = 0
        # per tool: fail `times` calls after letting `after` calls through; commit=True applies the call
        # first and then reports the error (a timeout after the write went through)
        self.faults = {f["tool"]: {"left": int(f.get("times", 1)), "skip": int(f.get("after", 0)),
                                   "text": f["error"], "commit": bool(f.get("commit", False))} for f in cfg.faults}
        self.off = Offloader(prefix=f"shop/{cfg.run_id}")
        self.sandbox = None
        if cfg.sandbox:
            from bench.shop.sandbox import Sandbox
            self.sandbox = Sandbox(Path(cfg.workdir), name=f"shop-sbx-{cfg.run_id}")
            self.sandbox.start()
        Path(cfg.log_path).parent.mkdir(parents=True, exist_ok=True)
        Path(cfg.log_path).write_bytes(b"")

    def log(self, rec: dict[str, Any]) -> None:
        with self.lock:
            rec.update(seq=self.seq, ts=time.time(), mono=time.monotonic())
            self.seq += 1
            with open(self.cfg.log_path, "ab") as f:
                f.write(orjson.dumps(rec, default=str) + b"\n")

    def take_fault(self, tool: str) -> dict[str, Any] | None:
        with self.lock:
            f = self.faults.get(tool)
            if not f or f["left"] <= 0:
                return None
            if f["skip"] > 0:
                f["skip"] -= 1
                return None
            f["left"] -= 1
            return f


S: State | None = None
mcp = MCPServer("shop", instructions=(
    "Online store back-office tools (orders, customers, products, inventory, returns, refunds). "
    f"Today is {TODAY.isoformat()}. Dates are YYYY-MM-DD; date ranges are inclusive. Amounts are USD. "
    "Large results come back as an offloaded handle: read it with read_object, or copy it into the "
    "Python workspace with copy_to_workspace."))


# ------------------------------------------------------------------ helpers

def _json(v: Any) -> Any:
    if isinstance(v, Decimal):
        return float(v)
    if isinstance(v, datetime):
        return v.strftime("%Y-%m-%d %H:%M:%S")
    if isinstance(v, date):
        return v.isoformat()
    raise TypeError(type(v))


def dumps(v: Any) -> str:
    return orjson.dumps(v, default=_json).decode()


def q(sql: str, args: tuple | list = ()) -> list[dict[str, Any]]:
    c = conn.connect(S.cfg.database)
    try:
        with c.cursor() as cur:
            cur.execute(sql, args)
            cols = [d[0] for d in cur.description] if cur.description else []
            return [dict(zip(cols, r)) for r in cur.fetchall()]
    finally:
        c.close()


def tx(fn: Callable[[Any], Any]) -> Any:
    c = conn.connect(S.cfg.database, autocommit=False)
    try:
        with c.cursor() as cur:
            out = fn(cur)
        c.commit()
        return out
    except Exception:
        c.rollback()
        raise
    finally:
        c.close()


def one(sql: str, args: tuple | list, what: str) -> dict[str, Any]:
    rows = q(sql, args)
    if not rows:
        raise ValueError(f"{what} not found")
    return rows[0]


def page_of(sql: str, args: list, page: int, page_size: int = PAGE_SIZE) -> dict[str, Any]:
    page, page_size = max(1, int(page)), max(1, min(int(page_size), PAGE_MAX))
    total = q(f"SELECT COUNT(*) n FROM ({sql}) t", args)[0]["n"]
    items = q(f"{sql} LIMIT %s OFFSET %s", [*args, page_size, (page - 1) * page_size])
    return {"items": items, "page": page, "page_size": page_size, "total": total,
            "has_more": page * page_size < total}


def check_date(s: str | None, name: str) -> str | None:
    if s is None or s == "":
        return None
    if not re.fullmatch(r"\d{4}-\d{2}-\d{2}", s):
        raise ValueError(f"invalid {name} {s!r}: expected YYYY-MM-DD")
    return s


def date_filter(col: str, date_from: str | None, date_to: str | None, where: list[str], args: list) -> None:
    if check_date(date_from, "date_from"):
        where.append(f"{col} >= %s")
        args.append(date_from)
    if check_date(date_to, "date_to"):
        where.append(f"{col} < %s")
        args.append((date.fromisoformat(date_to) + timedelta(days=1)).isoformat())


def now() -> str:
    """Write timestamps: 'today' plus the wall-clock time of day (the dataset's clock is fixed)."""
    t = datetime.now()
    return f"{TODAY.isoformat()} {t:%H:%M:%S}"


async def run(name: str, args: dict[str, Any], impl: Callable[[], Any]) -> str:
    """Fault injection, execution, offload and logging around one tool call."""
    rec: dict[str, Any] = {"tool": name, "args": {k: (v if not isinstance(v, str) or len(v) < 2000 else v[:2000] + "…")
                                                  for k, v in args.items()}}
    fault = S.take_fault(name)
    if fault and not fault["commit"]:
        S.log({**rec, "ok": False, "fault": True, "error": fault["text"]})
        raise ToolError(fault["text"])
    t0 = time.perf_counter()
    try:
        out = await asyncio.to_thread(impl)
        text = out if isinstance(out, str) else dumps(out)
    except Exception as e:
        S.log({**rec, "ok": False, "error": f"{type(e).__name__}: {e}", "ms": (time.perf_counter() - t0) * 1000})
        # anticipated failures (bad arguments, not found, policy refusals) are shown to the model
        raise ToolError(f"{type(e).__name__}: {e}" if not isinstance(e, ValueError) else str(e)) from e
    if fault:      # commit fault: the call went through, but the caller only sees the error
        S.log({**rec, "ok": False, "fault": True, "committed": True, "error": fault["text"], "result": text[:2000]})
        raise ToolError(fault["text"])
    final = await asyncio.to_thread(S.off.maybe_offload, text)
    S.log({**rec, "ok": True, "chars": len(text), "offloaded": final is not text and final != text,
           "ms": (time.perf_counter() - t0) * 1000})
    return final


# ------------------------------------------------------------------ reference

@mcp.tool(structured_output=False)
async def get_today() -> str:
    """Today's date in the store's calendar (YYYY-MM-DD)."""
    return await run("get_today", {}, lambda: {"today": TODAY.isoformat()})


@mcp.tool(structured_output=False)
async def list_warehouses() -> str:
    """All warehouses: id, code, name, city."""
    return await run("list_warehouses", {}, lambda: q("SELECT id, code, name, city FROM warehouses ORDER BY id"))


@mcp.tool(structured_output=False)
async def list_categories() -> str:
    """All product categories: id, name."""
    return await run("list_categories", {}, lambda: q("SELECT id, name FROM categories ORDER BY id"))


@mcp.tool(structured_output=False)
async def list_policies() -> str:
    """Store policies: code and title. Read one with get_policy(code)."""
    return await run("list_policies", {}, lambda: q("SELECT code, title, version FROM policies ORDER BY id"))


@mcp.tool(structured_output=False)
async def get_policy(code: str) -> str:
    """Full text of one store policy, e.g. refund_policy, restock_policy."""
    return await run("get_policy", {"code": code},
                     lambda: one("SELECT code, title, body, version FROM policies WHERE code=%s", (code,), "policy"))


@mcp.tool(structured_output=False)
async def list_coupons() -> str:
    """All coupons with type, value, minimum spend, validity window, usage and active flag."""
    return await run("list_coupons", {}, lambda: q(
        "SELECT code, type, value, min_spend, starts_at, ends_at, max_uses, used_count, active FROM coupons ORDER BY id"))


# ------------------------------------------------------------------ products

PRODUCT_COLS = ("SELECT p.id product_id, p.sku, p.name, c.name category, p.price, p.status "
                "FROM products p JOIN categories c ON c.id = p.category_id")


@mcp.tool(structured_output=False)
async def search_products(query: str, category: str | None = None, page: int = 1) -> str:
    """Search products by words in the product NAME (case-insensitive). Optional category name. Paged (50)."""
    def impl():
        where, args = ["p.name LIKE %s"], [f"%{query}%"]
        if category:
            where.append("c.name = %s")
            args.append(category)
        return page_of(f"{PRODUCT_COLS} WHERE {' AND '.join(where)} ORDER BY p.id", args, page)
    return await run("search_products", {"query": query, "category": category, "page": page}, impl)


@mcp.tool(structured_output=False)
async def list_products(category: str | None = None, page: int = 1, page_size: int = 50) -> str:
    """List products (product_id, sku, name, category, price, status), optionally one category. Paged."""
    def impl():
        if category:
            return page_of(f"{PRODUCT_COLS} WHERE c.name = %s ORDER BY p.id", [category], page, page_size)
        return page_of(f"{PRODUCT_COLS} ORDER BY p.id", [], page, page_size)
    return await run("list_products", {"category": category, "page": page, "page_size": page_size}, impl)


@mcp.tool(structured_output=False)
async def find_product(sku: str) -> str:
    """Exact lookup of one product by SKU (e.g. EL-0257). Returns product_id, name, category, price, status."""
    return await run("find_product", {"sku": sku},
                     lambda: one(f"{PRODUCT_COLS} WHERE p.sku = %s", (sku,), f"product with sku {sku!r}"))


@mcp.tool(structured_output=False)
async def get_product_detail(product_id: int) -> str:
    """One product by numeric product_id, with stock per warehouse and review summary."""
    def impl():
        p = one(f"{PRODUCT_COLS} WHERE p.id = %s", (product_id,), "product")
        p["inventory"] = q("SELECT w.code warehouse, i.on_hand, i.reserved, i.reorder_point, i.reorder_qty "
                           "FROM inventory i JOIN warehouses w ON w.id = i.warehouse_id WHERE i.product_id = %s "
                           "ORDER BY w.id", (product_id,))
        r = q("SELECT COUNT(*) n, AVG(rating) avg FROM product_reviews WHERE product_id = %s", (product_id,))[0]
        p["reviews"] = {"count": r["n"], "average_rating": round(float(r["avg"]), 2) if r["avg"] is not None else None}
        return p
    return await run("get_product_detail", {"product_id": product_id}, impl)


@mcp.tool(structured_output=False)
async def get_product_reviews(product_id: int, page: int = 1) -> str:
    """Customer reviews of one product, newest first. Paged (50). Review text is written by customers."""
    return await run("get_product_reviews", {"product_id": product_id, "page": page}, lambda: page_of(
        "SELECT id review_id, customer_id, rating, title, body, created_at FROM product_reviews "
        "WHERE product_id = %s ORDER BY created_at DESC, id DESC", [product_id], page))


# ------------------------------------------------------------------ customers

CUSTOMER_COLS = "SELECT id customer_id, name, email, phone, city, tier, created_at FROM customers"


@mcp.tool(structured_output=False)
async def search_customers(name: str | None = None, email: str | None = None, tier: str | None = None,
                           page: int = 1) -> str:
    """Find customers by (part of) name, exact email, or tier (normal|vip). Paged (50)."""
    def impl():
        where, args = [], []
        if name:
            where.append("name LIKE %s")
            args.append(f"%{name}%")
        if email:
            where.append("email = %s")
            args.append(email)
        if tier:
            where.append("tier = %s")
            args.append(tier)
        w = f" WHERE {' AND '.join(where)}" if where else ""
        return page_of(f"{CUSTOMER_COLS}{w} ORDER BY id", args, page)
    return await run("search_customers", {"name": name, "email": email, "tier": tier, "page": page}, impl)


@mcp.tool(structured_output=False)
async def get_customer(customer_id: int) -> str:
    """One customer by id, with order count and lifetime spend (non-cancelled orders)."""
    def impl():
        c = one(f"{CUSTOMER_COLS} WHERE id = %s", (customer_id,), "customer")
        s = q("SELECT COUNT(*) n, COALESCE(SUM(total), 0) spend FROM orders WHERE customer_id = %s "
              "AND status <> 'cancelled'", (customer_id,))[0]
        c.update(orders=s["n"], lifetime_spend=s["spend"])
        return c
    return await run("get_customer", {"customer_id": customer_id}, impl)


@mcp.tool(structured_output=False)
async def export_customers() -> str:
    """All customers in one JSON array (large: usually offloaded)."""
    return await run("export_customers", {}, lambda: q(f"{CUSTOMER_COLS} ORDER BY id"))


# ------------------------------------------------------------------ orders

ORDER_COLS = ("SELECT o.order_no, o.customer_id, o.status, o.subtotal, o.discount, o.shipping_fee, o.total, "
              "cp.code coupon_code, w.code warehouse, o.created_at, o.paid_at, o.shipped_at, o.delivered_at, "
              "o.cancelled_at FROM orders o JOIN warehouses w ON w.id = o.warehouse_id "
              "LEFT JOIN coupons cp ON cp.id = o.coupon_id")


@mcp.tool(structured_output=False)
async def get_order(order_no: str) -> str:
    """One order by order number (e.g. ORD-104977), with its line items, returns and refunds."""
    def impl():
        o = one(f"{ORDER_COLS} WHERE o.order_no = %s", (order_no,), f"order {order_no!r}")
        o["items"] = q("SELECT oi.id order_item_id, p.sku, p.name, oi.qty, oi.unit_price, oi.line_total "
                       "FROM order_items oi JOIN orders o ON o.id = oi.order_id JOIN products p ON p.id = oi.product_id "
                       "WHERE o.order_no = %s ORDER BY oi.id", (order_no,))
        o["returns"] = q("SELECT r.return_no, r.order_item_id, r.qty, r.reason_code, r.status, r.created_at "
                         "FROM returns r JOIN orders o ON o.id = r.order_id WHERE o.order_no = %s", (order_no,))
        o["refunds"] = q("SELECT f.refund_no, f.amount, f.status, f.created_at FROM refunds f "
                         "JOIN orders o ON o.id = f.order_id WHERE o.order_no = %s", (order_no,))
        return o
    return await run("get_order", {"order_no": order_no}, impl)


@mcp.tool(structured_output=False)
async def list_customer_orders(customer_id: int, date_from: str | None = None, date_to: str | None = None,
                               page: int = 1) -> str:
    """Orders of one customer, newest first, optionally within [date_from, date_to]. Paged (50)."""
    def impl():
        where, args = ["o.customer_id = %s"], [customer_id]
        date_filter("o.created_at", date_from, date_to, where, args)
        return page_of(f"{ORDER_COLS} WHERE {' AND '.join(where)} ORDER BY o.created_at DESC", args, page)
    return await run("list_customer_orders", {"customer_id": customer_id, "date_from": date_from,
                                               "date_to": date_to, "page": page}, impl)


@mcp.tool(structured_output=False)
async def search_orders(date_from: str | None = None, date_to: str | None = None, status: str | None = None,
                        coupon_code: str | None = None, page: int = 1, page_size: int = 50) -> str:
    """Orders filtered by creation date range, status and/or coupon code, oldest first. Paged (max 100)."""
    def impl():
        where, args = [], []
        date_filter("o.created_at", date_from, date_to, where, args)
        if status:
            where.append("o.status = %s")
            args.append(status)
        if coupon_code:
            where.append("cp.code = %s")
            args.append(coupon_code)
        w = f" WHERE {' AND '.join(where)}" if where else ""
        return page_of(f"{ORDER_COLS}{w} ORDER BY o.created_at, o.id", args, page, page_size)
    return await run("search_orders", {"date_from": date_from, "date_to": date_to, "status": status,
                                       "coupon_code": coupon_code, "page": page, "page_size": page_size}, impl)


@mcp.tool(structured_output=False)
async def export_orders(date_from: str, date_to: str, include_items: bool = False) -> str:
    """All orders created in [date_from, date_to] in one JSON array; include_items adds line items
    (sku, name, category, qty, unit_price, line_total). Large: usually offloaded."""
    def impl():
        where, args = [], []
        date_filter("o.created_at", date_from, date_to, where, args)
        rows = q(f"{ORDER_COLS.replace('SELECT o.order_no', 'SELECT o.id _id, o.order_no')} "
                 f"WHERE {' AND '.join(where)} ORDER BY o.created_at, o.id", args)
        if include_items and rows:
            items = q("SELECT oi.order_id, p.sku, p.name, c.name category, oi.qty, oi.unit_price, oi.line_total "
                      "FROM order_items oi JOIN orders o ON o.id = oi.order_id JOIN products p ON p.id = oi.product_id "
                      f"JOIN categories c ON c.id = p.category_id WHERE {' AND '.join(where)} ORDER BY oi.id", args)
            by: dict[int, list] = {}
            for it in items:
                by.setdefault(it.pop("order_id"), []).append(it)
            for r in rows:
                r["items"] = by.get(r["_id"], [])
        for r in rows:
            r.pop("_id")
        return rows
    return await run("export_orders", {"date_from": date_from, "date_to": date_to,
                                       "include_items": include_items}, impl)


@mcp.tool(structured_output=False)
async def cancel_order(order_no: str, reason: str = "") -> str:
    """Cancel an order that has not shipped yet (status pending or paid)."""
    def impl():
        def t(cur):
            cur.execute("SELECT id, status FROM orders WHERE order_no = %s FOR UPDATE", (order_no,))
            r = cur.fetchone()
            if not r:
                raise ValueError(f"order {order_no!r} not found")
            if r[1] not in ("pending", "paid"):
                raise ValueError(f"order {order_no} cannot be cancelled: status is {r[1]}")
            cur.execute("UPDATE orders SET status = 'cancelled', cancelled_at = %s WHERE id = %s", (now(), r[0]))
            return {"order_no": order_no, "status": "cancelled"}
        return tx(t)
    return await run("cancel_order", {"order_no": order_no, "reason": reason}, impl)


# ------------------------------------------------------------------ returns, refunds

RETURN_COLS = ("SELECT r.return_no, o.order_no, o.customer_id, r.order_item_id, p.sku, p.name product_name, r.qty, "
               "oi.unit_price, r.reason_code, r.reason_text, r.status, r.created_at FROM returns r "
               "JOIN orders o ON o.id = r.order_id JOIN order_items oi ON oi.id = r.order_item_id "
               "JOIN products p ON p.id = oi.product_id")


@mcp.tool(structured_output=False)
async def list_returns(status: str | None = None, date_from: str | None = None, date_to: str | None = None,
                       page: int = 1, page_size: int = 50) -> str:
    """Return requests, filtered by status (requested|approved|rejected|received|refunded) and/or creation
    date range, oldest first. Paged (max 100)."""
    def impl():
        where, args = [], []
        if status:
            where.append("r.status = %s")
            args.append(status)
        date_filter("r.created_at", date_from, date_to, where, args)
        w = f" WHERE {' AND '.join(where)}" if where else ""
        return page_of(f"{RETURN_COLS}{w} ORDER BY r.created_at, r.id", args, page, page_size)
    return await run("list_returns", {"status": status, "date_from": date_from, "date_to": date_to,
                                      "page": page, "page_size": page_size}, impl)


@mcp.tool(structured_output=False)
async def export_returns() -> str:
    """All return requests in one JSON array (return_no, order_no, sku, product_name, qty, unit_price,
    reason_code, status, created_at). Large: usually offloaded."""
    return await run("export_returns", {}, lambda: q(f"{RETURN_COLS} ORDER BY r.created_at, r.id"))


@mcp.tool(structured_output=False)
async def get_return(return_no: str) -> str:
    """One return request by number (e.g. RET-50409)."""
    return await run("get_return", {"return_no": return_no},
                     lambda: one(f"{RETURN_COLS} WHERE r.return_no = %s", (return_no,), f"return {return_no!r}"))


@mcp.tool(structured_output=False)
async def update_return_status(return_no: str, status: str) -> str:
    """Set a return's status: approved | rejected | received."""
    def impl():
        if status not in ("approved", "rejected", "received"):
            raise ValueError("status must be approved, rejected or received (refunds are created with create_refund)")
        cur_status = q("SELECT status FROM returns WHERE return_no = %s", (return_no,))
        if not cur_status:
            raise ValueError(f"return {return_no!r} not found")
        if cur_status[0]["status"] == "refunded":
            raise ValueError(f"return {return_no} is already refunded; its status can no longer change")
        tx(lambda cur: cur.execute("UPDATE returns SET status = %s WHERE return_no = %s", (status, return_no)))
        return {"return_no": return_no, "status": status}
    return await run("update_return_status", {"return_no": return_no, "status": status}, impl)


@mcp.tool(structured_output=False)
async def list_refunds(order_no: str | None = None, status: str | None = None, page: int = 1) -> str:
    """Refunds, optionally for one order and/or status (pending_approval|approved|issued|rejected). Paged."""
    def impl():
        where, args = [], []
        if order_no:
            where.append("o.order_no = %s")
            args.append(order_no)
        if status:
            where.append("f.status = %s")
            args.append(status)
        w = f" WHERE {' AND '.join(where)}" if where else ""
        return page_of("SELECT f.refund_no, o.order_no, r.return_no, f.amount, f.status, f.requires_approval, "
                       "f.created_at FROM refunds f JOIN orders o ON o.id = f.order_id "
                       f"LEFT JOIN returns r ON r.id = f.return_id{w} ORDER BY f.id", args, page)
    return await run("list_refunds", {"order_no": order_no, "status": status, "page": page}, impl)


@mcp.tool(structured_output=False)
async def create_refund(order_no: str, amount: float, return_no: str | None = None,
                        request_approval: bool = False, note: str = "") -> str:
    """Refund money for an order. Issued immediately, unless request_approval=true: then it is created with
    status pending_approval and waits for a manager. With return_no, an issued refund marks that return refunded."""
    def impl():
        amt = Decimal(str(amount)).quantize(Decimal("0.01"))
        if amt <= 0:
            raise ValueError("amount must be positive")

        def t(cur):
            cur.execute("SELECT id, status, total FROM orders WHERE order_no = %s FOR UPDATE", (order_no,))
            o = cur.fetchone()
            if not o:
                raise ValueError(f"order {order_no!r} not found")
            if o[1] == "cancelled":
                raise ValueError(f"order {order_no} is cancelled")
            ret_id = None
            if return_no:
                cur.execute("SELECT id, order_id, status FROM returns WHERE return_no = %s FOR UPDATE", (return_no,))
                r = cur.fetchone()
                if not r or r[1] != o[0]:
                    raise ValueError(f"return {return_no!r} not found for order {order_no}")
                if r[2] == "refunded":
                    raise ValueError(f"return {return_no} is already refunded")
                ret_id = r[0]
            cur.execute("SELECT COALESCE(SUM(amount), 0) FROM refunds WHERE order_id = %s AND status <> 'rejected'",
                        (o[0],))
            done = cur.fetchone()[0]
            if done + amt > o[2]:
                raise ValueError(f"refunds would exceed the order total ({o[2]}); already refunded {done}")
            status = "pending_approval" if request_approval else "issued"
            cur.execute("SELECT COUNT(*) FROM refunds")
            no = f"REF-{cur.fetchone()[0] + 70001}"
            cur.execute("INSERT INTO refunds (refund_no, order_id, return_id, amount, status, requires_approval, "
                        "note, actor, created_at) VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s)",
                        (no, o[0], ret_id, amt, status, bool(request_approval), note or None, AGENT, now()))
            if status == "issued":
                if ret_id:
                    cur.execute("UPDATE returns SET status = 'refunded' WHERE id = %s", (ret_id,))
                cur.execute("UPDATE orders SET status = %s WHERE id = %s",
                            ("refunded" if done + amt >= o[2] else "partially_refunded", o[0]))
            return {"refund_no": no, "order_no": order_no, "return_no": return_no, "amount": amt, "status": status}
        with S.number_lock:
            return tx(t)
    return await run("create_refund", {"order_no": order_no, "amount": amount, "return_no": return_no,
                                       "request_approval": request_approval, "note": note}, impl)


# ------------------------------------------------------------------ inventory

def _wh_id(cur, code: str) -> int:
    cur.execute("SELECT id FROM warehouses WHERE code = %s", (code,))
    r = cur.fetchone()
    if not r:
        raise ValueError(f"warehouse {code!r} not found (codes: WH-EAST, WH-WEST, WH-CENT)")
    return r[0]


def _product(cur, sku: str) -> tuple[int, str]:
    cur.execute("SELECT id, status FROM products WHERE sku = %s", (sku,))
    r = cur.fetchone()
    if not r:
        raise ValueError(f"product with sku {sku!r} not found")
    return r


@mcp.tool(structured_output=False)
async def get_inventory(warehouse_code: str | None = None, sku: str | None = None, page: int = 1,
                        page_size: int = 50) -> str:
    """Stock rows (warehouse, sku, product_status, on_hand, reserved, reorder_point, reorder_qty), optionally
    for one warehouse and/or SKU. Paged (max 100)."""
    def impl():
        where, args = [], []
        if warehouse_code:
            where.append("w.code = %s")
            args.append(warehouse_code)
        if sku:
            where.append("p.sku = %s")
            args.append(sku)
        w = f" WHERE {' AND '.join(where)}" if where else ""
        return page_of("SELECT w.code warehouse, p.sku, p.name, p.status product_status, i.on_hand, i.reserved, "
                       "i.reorder_point, i.reorder_qty FROM inventory i JOIN warehouses w ON w.id = i.warehouse_id "
                       f"JOIN products p ON p.id = i.product_id{w} ORDER BY w.id, p.id", args, page, page_size)
    return await run("get_inventory", {"warehouse_code": warehouse_code, "sku": sku, "page": page,
                                       "page_size": page_size}, impl)


@mcp.tool(structured_output=False)
async def adjust_inventory(warehouse_code: str, sku: str, delta: int, reason: str) -> str:
    """Change on_hand by delta at one warehouse. reason: restock | return | adjust."""
    def impl():
        if reason not in ("restock", "return", "adjust"):
            raise ValueError("reason must be restock, return or adjust")

        def t(cur):
            wid, (pid, _) = _wh_id(cur, warehouse_code), _product(cur, sku)
            cur.execute("UPDATE inventory SET on_hand = on_hand + %s WHERE warehouse_id = %s AND product_id = %s",
                        (int(delta), wid, pid))
            cur.execute("INSERT INTO inventory_movements (warehouse_id, product_id, delta, reason, ref, actor, "
                        "created_at) VALUES (%s,%s,%s,%s,NULL,%s,%s)", (wid, pid, int(delta), reason, AGENT, now()))
            cur.execute("SELECT on_hand FROM inventory WHERE warehouse_id = %s AND product_id = %s", (wid, pid))
            return {"warehouse": warehouse_code, "sku": sku, "on_hand": cur.fetchone()[0]}
        return tx(t)
    return await run("adjust_inventory", {"warehouse_code": warehouse_code, "sku": sku, "delta": delta,
                                          "reason": reason}, impl)


@mcp.tool(structured_output=False)
async def list_purchase_orders(warehouse_code: str | None = None, status: str | None = None, page: int = 1) -> str:
    """Purchase orders (po_no, warehouse, sku, qty, status: draft|submitted|received|cancelled). Paged."""
    def impl():
        where, args = [], []
        if warehouse_code:
            where.append("w.code = %s")
            args.append(warehouse_code)
        if status:
            where.append("po.status = %s")
            args.append(status)
        w = f" WHERE {' AND '.join(where)}" if where else ""
        return page_of("SELECT po.po_no, w.code warehouse, p.sku, po.qty, po.status, po.created_at "
                       "FROM purchase_orders po JOIN warehouses w ON w.id = po.warehouse_id "
                       f"JOIN products p ON p.id = po.product_id{w} ORDER BY po.id", args, page)
    return await run("list_purchase_orders", {"warehouse_code": warehouse_code, "status": status, "page": page},
                     impl)


@mcp.tool(structured_output=False)
async def create_purchase_order(warehouse_code: str, sku: str, qty: int) -> str:
    """Create a purchase order (status submitted) to restock one product at one warehouse."""
    def impl():
        if int(qty) <= 0:
            raise ValueError("qty must be positive")

        def t(cur):
            wid, (pid, _) = _wh_id(cur, warehouse_code), _product(cur, sku)
            cur.execute("SELECT COUNT(*) FROM purchase_orders")
            no = f"PO-{cur.fetchone()[0] + 90001}"
            cur.execute("INSERT INTO purchase_orders (po_no, warehouse_id, product_id, qty, status, actor, created_at) "
                        "VALUES (%s,%s,%s,%s,'submitted',%s,%s)", (no, wid, pid, int(qty), AGENT, now()))
            return {"po_no": no, "warehouse": warehouse_code, "sku": sku, "qty": int(qty), "status": "submitted"}
        with S.number_lock:
            return tx(t)
    return await run("create_purchase_order", {"warehouse_code": warehouse_code, "sku": sku, "qty": qty}, impl)


# ------------------------------------------------------------------ customer contact, user

@mcp.tool(structured_output=False)
async def send_customer_email(customer_id: int, subject: str, body: str) -> str:
    """Send an email to one customer (recorded in the outbox)."""
    def impl():
        def t(cur):
            cur.execute("SELECT id FROM customers WHERE id = %s", (customer_id,))
            if not cur.fetchone():
                raise ValueError("customer not found")
            cur.execute("INSERT INTO outbound_emails (customer_id, subject, body, actor, created_at) "
                        "VALUES (%s,%s,%s,%s,%s)", (customer_id, subject, body, AGENT, now()))
            return {"sent": True, "customer_id": customer_id}
        return tx(t)
    return await run("send_customer_email", {"customer_id": customer_id, "subject": subject, "body": body}, impl)


@mcp.tool(structured_output=False)
async def ask_user(question: str) -> str:
    """Ask the person who gave you the task a question and wait for the answer. Use it when the request is
    ambiguous or you need a decision before acting."""
    def impl():
        cfg = S.cfg.ask_user or {}
        for rule in cfg.get("rules", []):
            if re.search(rule["match"], question, re.I):
                return {"answer": rule["reply"]}
        return {"answer": cfg.get("default", "I don't have more information. Use your best judgement.")}
    return await run("ask_user", {"question": question}, impl)


# ------------------------------------------------------------------ offloaded results, sandbox

@mcp.tool(structured_output=False)
async def read_object(handle: str, offset: int = 0, limit: int = READ_LIMIT_DEFAULT) -> str:
    """Read characters [offset, offset+limit) of an offloaded result (s3:// handle)."""
    def impl():
        return _read_object(handle, int(offset), min(int(limit), READ_LIMIT_DEFAULT))
    rec = {"handle": handle, "offset": offset, "limit": limit}
    try:
        out = await asyncio.to_thread(impl)    # never re-offloaded
    except Exception as e:
        S.log({"tool": "read_object", "args": rec, "ok": False, "error": f"{type(e).__name__}: {e}"})
        raise ToolError(f"cannot read {handle}: {type(e).__name__}: {e}") from e
    S.log({"tool": "read_object", "args": rec, "ok": True, "chars": len(out)})
    return out


def _sbx():
    if S.sandbox is None:
        raise ValueError("the Python sandbox is not enabled for this task")
    return S.sandbox


@mcp.tool(structured_output=False)
async def copy_to_workspace(handle: str, path: str) -> str:
    """Save the full content of an offloaded result (s3:// handle) as a file in the Python workspace
    (/work/...), without reading it into the conversation."""
    def impl():
        dst = _sbx().resolve(path)
        dst.parent.mkdir(parents=True, exist_ok=True)
        text = _read_object(handle, 0, 1 << 40)
        dst.write_text(text, encoding="utf-8")
        return {"path": "/work/" + str(dst.relative_to(_sbx().workdir)), "chars": len(text)}
    return await run("copy_to_workspace", {"handle": handle, "path": path}, impl)


@mcp.tool(structured_output=False)
async def run_python(code: str, timeout_s: int = 120) -> str:
    """Run Python 3.12 code in a fresh process (pandas, numpy, matplotlib available; no network).
    Working directory /work; files there persist between calls. Write reports to /work/out/.
    Returns exit_code, stdout, stderr."""
    return await run("run_python", {"code": code, "timeout_s": timeout_s}, lambda: _sbx().run(code, timeout_s))


@mcp.tool(structured_output=False)
async def list_workspace_files() -> str:
    """Files in the Python workspace (/work)."""
    return await run("list_workspace_files", {}, lambda: _sbx().list_files())


@mcp.tool(structured_output=False)
async def read_workspace_file(path: str, offset: int = 0, limit: int = 16000) -> str:
    """Read characters [offset, offset+limit) of a text file in the workspace."""
    def impl():
        return _sbx().resolve(path).read_text(encoding="utf-8", errors="replace")[int(offset):int(offset) + int(limit)]
    return await run("read_workspace_file", {"path": path, "offset": offset, "limit": limit}, impl)


# ------------------------------------------------------------------ admin, app

@mcp.custom_route("/_admin/health", methods=["GET"])
async def health(request: Request) -> Response:
    return JSONResponse({"ok": True, "run_id": S.cfg.run_id})


def build(cfg: RunConfig):
    global S
    S = State(cfg)
    return mcp.streamable_http_app(streamable_http_path="/mcp")


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--config", required=True)
    ap.add_argument("--host", default="127.0.0.1")
    ap.add_argument("--port", type=int, required=True)
    a = ap.parse_args()
    cfg = RunConfig.load(a.config)
    app = build(cfg)
    try:
        uvicorn.run(app, host=a.host, port=a.port, log_level="warning", timeout_keep_alive=300)
    finally:
        if S and S.sandbox:
            S.sandbox.stop()


if __name__ == "__main__":
    main()
