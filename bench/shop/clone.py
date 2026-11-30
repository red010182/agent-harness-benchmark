"""Per-run copy of the shop database: every run starts from the same seeded state (intel_shop)."""

from __future__ import annotations

from bench.mariadb import conn

TEMPLATE = "intel_shop"


def clone(dst: str, src: str = TEMPLATE) -> str:
    c = conn.connect("bench")
    try:
        with c.cursor() as cur:
            cur.execute(f"DROP DATABASE IF EXISTS `{dst}`")
            cur.execute(f"CREATE DATABASE `{dst}` CHARACTER SET utf8mb4")
            cur.execute("SELECT table_name FROM information_schema.tables WHERE table_schema=%s", (src,))
            tables = [r[0] for r in cur.fetchall()]
            cur.execute("SET FOREIGN_KEY_CHECKS=0")
            for t in tables:
                cur.execute(f"CREATE TABLE `{dst}`.`{t}` LIKE `{src}`.`{t}`")
                cur.execute(f"INSERT INTO `{dst}`.`{t}` SELECT * FROM `{src}`.`{t}`")
            cur.execute("SET FOREIGN_KEY_CHECKS=1")
    finally:
        c.close()
    return dst


def drop(name: str) -> None:
    if name == TEMPLATE:
        raise ValueError("refusing to drop the template database")
    c = conn.connect("bench")
    try:
        with c.cursor() as cur:
            cur.execute(f"DROP DATABASE IF EXISTS `{name}`")
    finally:
        c.close()
