"""
Query performance diagnostic script.
Runs EXPLAIN ANALYZE on every query used by the API endpoints and prints
execution time + scan type so you know which columns need indexes.

Run inside the fastapi container:
  docker exec -it trading-fastapi python /root/task/query_perf.py
"""

import asyncio
import re
import asyncpg

DB_DSN = "postgresql://traderadmin:tradepass2024@postgres:5432/tradingdb"

# Representative values from the seeded data
SAMPLE_PORTFOLIO_ID = 1
SAMPLE_TRADE_ID = 1

QUERIES = [
    {
        "label": "GET /portfolio/{id}/summary  — fetch all trades for a portfolio",
        "endpoint": "get_portfolio_summary",
        "sql": f"SELECT * FROM trades WHERE portfolio_id = {SAMPLE_PORTFOLIO_ID}",
    },
    {
        "label": "POST /portfolio/{id}/trade  — insert a new trade",
        "endpoint": "make_trade (INSERT)",
        "sql": (
            "INSERT INTO trades (portfolio_id, ticker, side, amount, price, trade_time, status) "
            "VALUES (1, 'AAPL', 'buy', 10.0, 175.50, NOW(), 'executed') RETURNING id"
        ),
    },
    {
        "label": "POST /portfolio/{id}/trade  — refresh trade by PK after insert",
        "endpoint": "make_trade (SELECT by PK)",
        "sql": f"SELECT * FROM trades WHERE id = {SAMPLE_TRADE_ID}",
    },
    {
        "label": "background audit_trade_event  — insert audit log",
        "endpoint": "audit_trade_event (INSERT)",
        "sql": (
            "INSERT INTO audit_logs (trade_id, event_type, event_data, log_timestamp) "
            f"VALUES ({SAMPLE_TRADE_ID}, 'TRADE_EXECUTED', '{{\"msg\": \"Executed trade\"}}', NOW())"
        ),
    },
    {
        "label": "GET /audit/{trade_id}  — fetch audit logs ordered by timestamp",
        "endpoint": "get_audit_logs",
        "sql": (
            f"SELECT * FROM audit_logs WHERE trade_id = {SAMPLE_TRADE_ID} "
            "ORDER BY log_timestamp DESC"
        ),
    },
]


def parse_explain(rows: list[str]) -> dict:
    """Extract planning time, execution time, and scan nodes from EXPLAIN output."""
    full = "\n".join(rows)
    plan_time = re.search(r"Planning Time:\s+([\d.]+)\s+ms", full)
    exec_time = re.search(r"Execution Time:\s+([\d.]+)\s+ms", full)
    scans = re.findall(r"(Seq Scan|Index Scan|Index Only Scan|Bitmap Heap Scan)\s+on\s+(\w+)", full)
    return {
        "planning_ms": float(plan_time.group(1)) if plan_time else None,
        "execution_ms": float(exec_time.group(1)) if exec_time else None,
        "scans": scans,
        "raw": full,
    }


def flag(execution_ms: float | None) -> str:
    if execution_ms is None:
        return ""
    if execution_ms > 100:
        return "  *** SLOW ***"
    if execution_ms > 20:
        return "  ** moderate **"
    return ""


async def run():
    conn = await asyncpg.connect(DB_DSN)

    print("=" * 70)
    print("  QUERY PERFORMANCE DIAGNOSTIC")
    print("=" * 70)

    for q in QUERIES:
        print(f"\n{'─' * 70}")
        print(f"  Endpoint : {q['label']}")
        print(f"  SQL      : {q['sql'][:120]}{'...' if len(q['sql']) > 120 else ''}")

        # Wrap writes in a transaction we roll back so we don't pollute data
        is_write = q["sql"].strip().upper().startswith(("INSERT", "UPDATE", "DELETE"))

        try:
            if is_write:
                async with conn.transaction():
                    rows = await conn.fetch(f"EXPLAIN (ANALYZE, BUFFERS, FORMAT TEXT) {q['sql']}")
                    result = parse_explain([r[0] for r in rows])
                    raise asyncpg.PostgresError  # force rollback
            else:
                rows = await conn.fetch(f"EXPLAIN (ANALYZE, BUFFERS, FORMAT TEXT) {q['sql']}")
                result = parse_explain([r[0] for r in rows])
        except asyncpg.PostgresError:
            # rolled back write — re-run explain outside transaction for timing
            rows = await conn.fetch(f"EXPLAIN (ANALYZE, BUFFERS, FORMAT TEXT) {q['sql']}")
            result = parse_explain([r[0] for r in rows])

        print(f"  Planning : {result['planning_ms']} ms")
        print(f"  Execution: {result['execution_ms']} ms{flag(result['execution_ms'])}")

        if result["scans"]:
            for scan_type, table in result["scans"]:
                marker = "  [!] SEQ SCAN — consider an index" if scan_type == "Seq Scan" else "  [ok]"
                print(f"  Scan     : {scan_type} on {table}{marker}")
        else:
            print("  Scan     : (none detected — likely using PK/index already)")

        # Print the relevant part of the plan (first 10 lines)
        plan_lines = result["raw"].splitlines()
        print("  Plan (first 10 lines):")
        for line in plan_lines[:10]:
            print(f"    {line}")
        if len(plan_lines) > 10:
            print(f"    ... ({len(plan_lines) - 10} more lines)")

    await conn.close()

    print(f"\n{'=' * 70}")
    print("  SUMMARY — columns to consider indexing:")
    print("  trades.portfolio_id     →  used in WHERE by get_portfolio_summary")
    print("  audit_logs.trade_id     →  used in WHERE by get_audit_logs")
    print("  audit_logs.log_timestamp→  used in ORDER BY by get_audit_logs")
    print("=" * 70)


if __name__ == "__main__":
    asyncio.run(run())
