"""Async REST API over the gold layer."""

import os

import psycopg
from fastapi import FastAPI, HTTPException
from psycopg.rows import dict_row

app = FastAPI(title="Transaction Data Platform API")

CONNINFO = (
    f"host={os.environ.get('DB_HOST', 'localhost')} "
    "port=5432 dbname=transactions user=nicole "
    f"password={os.environ.get('DB_PASSWORD', 'local_dev_only')}"
)


async def fetch_all(query: str, params: tuple = ()) -> list[dict]:
    async with await psycopg.AsyncConnection.connect(
        CONNINFO, row_factory=dict_row
    ) as conn:
        async with conn.cursor() as cur:
            await cur.execute(query, params)
            return await cur.fetchall()


@app.get("/health")
async def health():
    return {"status": "ok"}


@app.get("/revenue/daily")
async def daily_revenue():
    return await fetch_all(
        """
        SELECT date_day, SUM(amount) AS revenue, COUNT(*) AS transactions
        FROM gold.fact_transactions
        WHERE status = 'approved'
        GROUP BY date_day
        ORDER BY date_day
        """
    )


@app.get("/customers/{customer_id}/summary")
async def customer_summary(customer_id: int):
    rows = await fetch_all(
        """
    WITH current_customer AS (
        SELECT customer_id, full_name, segment
        FROM gold.dim_customer
        WHERE customer_id = %s AND is_current
)
    SELECT
        cc.customer_id,
        cc.full_name,
        cc.segment,
        COUNT(f.transaction_id) AS transactions,
        COALESCE(SUM(f.amount), 0) AS total_spent
    FROM current_customer cc
    LEFT JOIN gold.dim_customer versions
        ON versions.customer_id = cc.customer_id
    LEFT JOIN gold.fact_transactions f
        ON f.customer_key = versions.customer_key AND f.status = 'approved'
    GROUP BY cc.customer_id, cc.full_name, cc.segment
        """,
        (customer_id,),
    )
    if not rows:
        raise HTTPException(status_code=404, detail="Customer not found")
    return rows[0]