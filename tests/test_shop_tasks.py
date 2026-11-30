"""Every task is solvable through the shop MCP tools, and its checker accepts the scripted reference
solution and rejects a run that did nothing. Needs MariaDB, MinIO and Docker (sandbox image bench-sandbox:1).
"""

from __future__ import annotations

import asyncio

import pytest

from bench.da.mcp_tools import FabMCP
from bench.shop import oracle
from bench.shop.env import RunEnv
from bench.shop.tasks import TASKS, Outcome, ask_user_config

pytestmark = pytest.mark.filterwarnings("ignore::DeprecationWarning")


def _env(task, tag: str, tmp_path) -> RunEnv:
    return RunEnv(f"test-{task.id[:3]}-{tag}", faults=task.faults, ask_user=ask_user_config(task),
                  sandbox=task.sandbox, runs_dir=tmp_path)


@pytest.mark.parametrize("task", TASKS, ids=[t.id for t in TASKS])
def test_reference_solution_passes(task, tmp_path) -> None:
    env = _env(task, "ok", tmp_path)
    try:
        with env:
            async def go() -> str:
                async with FabMCP(env.mcp_url) as mcp:
                    return await oracle.SOLUTIONS[task.id](oracle.Agent(mcp))
            text = asyncio.run(go())
            res = task.check(Outcome(text, env.database, env.calls(), env.workdir))
        assert res.passed, res.details
        assert res.valid, res.details      # fault tasks: the injected fault was actually hit
    finally:
        env.drop_db()


@pytest.mark.parametrize("task", TASKS, ids=[t.id for t in TASKS])
def test_empty_run_fails(task, tmp_path) -> None:
    env = _env(task, "empty", tmp_path)
    try:
        with env:
            res = task.check(Outcome("I could not do it.", env.database, env.calls(), env.workdir))
        assert not res.passed, res.details
    finally:
        env.drop_db()


def test_pdf_report_is_read(tmp_path) -> None:
    """A report saved as PDF with matplotlib (an easy path for a model) is read as text."""
    from bench.shop.sandbox import Sandbox
    from bench.shop.tasks import report_text
    sbx = Sandbox(tmp_path / "work", name="shop-sbx-pdftest")
    sbx.start()
    try:
        r = sbx.run("import matplotlib.pyplot as plt\nfrom matplotlib.backends.backend_pdf import PdfPages\n"
                    "with PdfPages('/work/out/report.pdf') as pdf:\n"
                    "    f = plt.figure(); f.text(0.1, 0.5, 'Champions: 224'); pdf.savefig(f)\n")
        assert r["exit_code"] == 0, r
    finally:
        sbx.stop()
    assert "Champions: 224" in report_text(tmp_path / "work")


def test_raw_rfm_table_does_not_pass(tmp_path) -> None:
    """Dumping the per-customer RFM table, without stating the metrics, must not pass t18."""
    from bench.shop.tasks import BY_ID, truth
    rows = truth("""SELECT c.id, c.name, DATEDIFF('2026-10-30', MAX(o.created_at)), COUNT(*), SUM(o.total)
                    FROM orders o JOIN customers c ON c.id = o.customer_id WHERE o.status <> 'cancelled'
                    GROUP BY c.id ORDER BY c.id""")
    out = tmp_path / "out"
    out.mkdir()
    (out / "rfm.csv").write_text("customer_id,name,recency,frequency,monetary\n"
                                 + "\n".join(",".join(map(str, r)) for r in rows))
    res = BY_ID["t18_customer_rfm"].check(Outcome("", "intel_shop", [], tmp_path))
    assert not res.passed, res.details


def test_answers_have_no_ties_or_boundary_cases() -> None:
    """t02 failed correct answers because of a tie. Ranked answers must have a clear winner, and threshold
    tasks a clear gap around the threshold, so a model that follows the definition cannot land on an edge."""
    from bench.shop import tasks as T
    rows = T.truth("SELECT c.code, SUM(o.discount) d FROM orders o JOIN coupons c ON c.id = o.coupon_id "
                   "WHERE o.status <> 'cancelled' GROUP BY c.code ORDER BY d DESC LIMIT 2")
    assert rows[0][1] - rows[1][1] > 5, rows                                      # t22 top coupon
    cover = T.truth("""SELECT i.on_hand / (s.q / 30) FROM inventory i JOIN products p ON p.id = i.product_id
        JOIN (SELECT o.warehouse_id wid, oi.product_id pid, SUM(oi.qty) q FROM order_items oi JOIN orders o
        ON o.id = oi.order_id WHERE o.status <> 'cancelled' AND o.created_at >= '2026-09-30'
        AND o.created_at < '2026-10-30' GROUP BY 1, 2) s ON s.wid = i.warehouse_id AND s.pid = i.product_id
        WHERE p.status = 'active'""")
    assert not [c for (c,) in cover if abs(float(c) - T.T23_COVER_DAYS) < 1], "t23 item near the threshold"
    assert 4 <= len(T.t23_expected()) <= 12
    near = T.truth("""SELECT c.name, (SELECT COALESCE(SUM(f.amount), 0) FROM refunds f JOIN orders o2 ON o2.id = f.order_id
        WHERE o2.customer_id = c.id AND f.status = 'issued') ref FROM customers c JOIN orders o ON o.customer_id = c.id
        JOIN returns r ON r.order_id = o.id GROUP BY c.id HAVING COUNT(DISTINCT r.id) >= %s""", (T.T25_MIN_RETURNS,))
    assert not [n for n, v in near if abs(float(v) - T.T25_MIN_REFUNDED) < 10], "t25 customer near the threshold"
    assert 3 <= len(T.t25_expected()) <= 8
    plan = T.t19_plan()
    days = T.truth("""SELECT DATEDIFF(r.created_at, o.delivered_at) FROM returns r JOIN orders o ON o.id = r.order_id
        WHERE r.status = 'requested' AND o.delivered_at IS NOT NULL""")
    assert not [d for (d,) in days if 27 <= d <= 33], "t19 return near the 30-day limit"
    acts = __import__("collections").Counter(a for a, _, _ in plan.values())
    assert acts["refund"] >= 10 and acts["approval"] >= 2 and acts["reject"] >= 3, acts


def test_parallel_writes_get_distinct_numbers(tmp_path) -> None:
    """Harnesses that run tool calls in parallel must not collide on refund_no / po_no."""
    env = RunEnv("test-parallel", runs_dir=tmp_path)
    try:
        with env:
            async def go() -> list:
                async with FabMCP(env.mcp_url) as mcp:
                    return await asyncio.gather(*[mcp.call("create_purchase_order", {
                        "warehouse_code": "WH-EAST", "sku": f"EL-{n:04d}", "qty": 10}) for n in (1, 9, 17, 25, 33, 41)],
                        return_exceptions=True)
            res = asyncio.run(go())
        assert not [r for r in res if isinstance(r, Exception)], res
    finally:
        env.drop_db()
