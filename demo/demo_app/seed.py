"""SQLite schema initialization and deterministic seed data for festival-shop."""

from __future__ import annotations

import sqlite3
import time


def seed_database(db_path: str, *, coupon_expires_at: float | None = None) -> None:
    """Create tables and reset seed rows in shop.db."""
    exp = coupon_expires_at if coupon_expires_at is not None else (time.time() + 3600.0)
    conn = sqlite3.connect(db_path, isolation_level=None)
    try:
        conn.execute("PRAGMA journal_mode = WAL")
        conn.executescript(
            """
            CREATE TABLE IF NOT EXISTS users (
                id TEXT PRIMARY KEY,
                email TEXT UNIQUE NOT NULL,
                name TEXT NOT NULL,
                role TEXT NOT NULL
            );
            CREATE TABLE IF NOT EXISTS products (
                sku TEXT PRIMARY KEY,
                stock INTEGER NOT NULL,
                price REAL NOT NULL,
                version INTEGER NOT NULL
            );
            CREATE TABLE IF NOT EXISTS coupons (
                code TEXT PRIMARY KEY,
                pct REAL NOT NULL,
                expires_at REAL NOT NULL
            );
            CREATE TABLE IF NOT EXISTS orders (
                id TEXT PRIMARY KEY,
                user_id TEXT NOT NULL,
                sku TEXT NOT NULL,
                qty INTEGER NOT NULL,
                total REAL NOT NULL,
                created_at REAL NOT NULL
            );
            """
        )
        conn.execute("BEGIN")
        conn.execute("DELETE FROM orders")
        conn.execute("DELETE FROM coupons")
        conn.execute("DELETE FROM products")
        conn.execute("DELETE FROM users")

        conn.executemany(
            "INSERT INTO users (id, email, name, role) VALUES (?, ?, ?, ?)",
            [
                ("u-cust-1", "alice@festival.example", "Alice Snow", "customer"),
                ("u-admin-1", "admin@festival.example", "Admin Frost", "admin"),
            ],
        )
        conn.execute(
            "INSERT INTO products (sku, stock, price, version) VALUES (?, ?, ?, ?)",
            ("WINTER-BLANKET", 5, 100.0, 1),
        )
        conn.execute(
            "INSERT INTO coupons (code, pct, expires_at) VALUES (?, ?, ?)",
            ("WINTER25", 25.0, exp),
        )
        conn.execute("COMMIT")
    except BaseException:
        try:
            conn.execute("ROLLBACK")
        except Exception:
            pass
        raise
    finally:
        conn.close()
