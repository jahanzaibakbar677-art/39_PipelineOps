"""Sample workflow 1: a retail ETL pipeline built as a DAG.

    extract_customers  extract_orders
            \\              /
             \\            /
              transform_data
                    |
              validate_data
                    |
                load_data

``extract_customers`` and ``extract_orders`` have no dependency on each
other (they could run in parallel); both feed into ``transform_data``,
which feeds ``validate_data``, which feeds ``load_data``. This
demonstrates fan-in, not just a linear chain.

All data is synthetic and generated in-process with a fixed seed, so the
workflow runs with no external services and is fully reproducible.
"""

from __future__ import annotations

import random
import sqlite3
from pathlib import Path
from typing import Any

from pipelineops.models import Task, Workflow

PROJECT_ROOT = Path(__file__).resolve().parent.parent
DB_PATH = PROJECT_ROOT / "db" / "pipelineops.db"

SEED = 42


def _rng(params: dict[str, Any]) -> random.Random:
    return random.Random(params.get("seed", SEED))


def extract_customers(context: dict[str, Any]) -> dict[str, Any]:
    params = context["params"]
    n = int(params.get("num_customers", 40))
    rng = _rng(params)
    first_names = ["Amara", "Liam", "Sofia", "Noah", "Zara", "Omar", "Elena", "Kai"]
    last_names = ["Khan", "Smith", "Garcia", "Chen", "Patel", "Novak", "Diallo"]
    countries = ["PK", "US", "DE", "BR", "IN", "GB"]

    customers = []
    for i in range(1, n + 1):
        customers.append(
            {
                "customer_id": i,
                "name": f"{rng.choice(first_names)} {rng.choice(last_names)}",
                "country": rng.choice(countries),
                # A small, deliberate quality issue: ~5% missing email.
                "email": None if rng.random() < 0.05 else f"customer{i}@example.com",
            }
        )
    return {"customers": customers}


def extract_orders(context: dict[str, Any]) -> dict[str, Any]:
    params = context["params"]
    num_customers = int(params.get("num_customers", 40))
    n = int(params.get("num_orders", 150))
    rng = _rng(params)
    statuses = ["completed", "pending", "cancelled"]

    orders = []
    for i in range(1, n + 1):
        orders.append(
            {
                "order_id": i,
                # ~3% of orders reference a non-existent customer, caught
                # downstream by the foreign-key validation rule.
                "customer_id": (
                    rng.randint(num_customers + 1, num_customers + 5)
                    if rng.random() < 0.03
                    else rng.randint(1, num_customers)
                ),
                "amount": round(rng.uniform(5.0, 500.0), 2),
                "status": rng.choice(statuses),
            }
        )
    return {"orders": orders}


def transform_data(context: dict[str, Any]) -> dict[str, Any]:
    upstream = context["upstream_results"]
    customers = upstream["extract_customers"]["customers"]
    orders = upstream["extract_orders"]["orders"]

    clean_customers = [c for c in customers if c["email"] is not None]
    valid_customer_ids = {c["customer_id"] for c in clean_customers}

    enriched_orders = []
    rejected_orders = []
    for order in orders:
        if order["customer_id"] not in valid_customer_ids:
            rejected_orders.append({**order, "reason": "unknown customer_id"})
            continue
        enriched_orders.append(order)

    return {
        "customers": clean_customers,
        "orders": enriched_orders,
        "rejected_orders": rejected_orders,
        "customers_dropped": len(customers) - len(clean_customers),
    }


def validate_data(context: dict[str, Any]) -> dict[str, Any]:
    data = context["upstream_results"]["transform_data"]
    customers = data["customers"]
    orders = data["orders"]

    errors = []
    if not customers:
        errors.append("no valid customers after transform")
    for order in orders:
        if order["amount"] <= 0:
            errors.append(f"order {order['order_id']} has non-positive amount")

    if errors:
        raise ValueError("; ".join(errors))

    return {
        "customers": customers,
        "orders": orders,
        "validated_customer_count": len(customers),
        "validated_order_count": len(orders),
    }


def load_data(context: dict[str, Any]) -> dict[str, Any]:
    data = context["upstream_results"]["validate_data"]
    DB_PATH.parent.mkdir(parents=True, exist_ok=True)

    conn = sqlite3.connect(DB_PATH)
    try:
        conn.execute(
            """
            CREATE TABLE IF NOT EXISTS rt_customers (
                customer_id INTEGER PRIMARY KEY,
                name TEXT NOT NULL,
                country TEXT NOT NULL,
                email TEXT NOT NULL
            )
            """
        )
        conn.execute(
            """
            CREATE TABLE IF NOT EXISTS rt_orders (
                order_id INTEGER PRIMARY KEY,
                customer_id INTEGER NOT NULL,
                amount REAL NOT NULL,
                status TEXT NOT NULL,
                FOREIGN KEY (customer_id) REFERENCES rt_customers (customer_id)
            )
            """
        )
        conn.execute("DELETE FROM rt_orders")
        conn.execute("DELETE FROM rt_customers")
        conn.executemany(
            "INSERT INTO rt_customers (customer_id, name, country, email) VALUES (?, ?, ?, ?)",
            [(c["customer_id"], c["name"], c["country"], c["email"]) for c in data["customers"]],
        )
        conn.executemany(
            "INSERT INTO rt_orders (order_id, customer_id, amount, status) VALUES (?, ?, ?, ?)",
            [(o["order_id"], o["customer_id"], o["amount"], o["status"]) for o in data["orders"]],
        )
        conn.commit()
    finally:
        conn.close()

    return {
        "loaded_customers": len(data["customers"]),
        "loaded_orders": len(data["orders"]),
        "db_path": str(DB_PATH),
    }


def build_workflow() -> Workflow:
    workflow = Workflow(
        workflow_id="retail_etl",
        description=(
            "Retail ETL: extracts synthetic customers/orders, transforms and "
            "validates them, then loads the accepted records into SQLite."
        ),
    )
    workflow.add_task(Task(task_id="extract_customers", func=extract_customers))
    workflow.add_task(Task(task_id="extract_orders", func=extract_orders))
    workflow.add_task(
        Task(
            task_id="transform_data",
            func=transform_data,
            depends_on=["extract_customers", "extract_orders"],
        )
    )
    workflow.add_task(
        Task(
            task_id="validate_data",
            func=validate_data,
            depends_on=["transform_data"],
            retries=1,
            retry_delay_seconds=0.1,
        )
    )
    workflow.add_task(
        Task(
            task_id="load_data",
            func=load_data,
            depends_on=["validate_data"],
            timeout_seconds=10,
        )
    )
    return workflow
