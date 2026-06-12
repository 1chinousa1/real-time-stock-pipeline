"""
app.py
---------------------------------------------------------------------
This script is the "API" stage of our pipeline.

What it does:
    Exposes a small REST API (using Flask) that lets anyone query
    the processed stock data stored in PostgreSQL by the consumer.

Endpoints:
    GET /                          -> simple health check / welcome message
    GET /stocks                    -> list of symbols currently tracked
    GET /stocks/<symbol>           -> most recent records for a symbol
    GET /stocks/<symbol>/latest    -> the single most recent record for a symbol

Why a separate API layer?
    The producer and consumer run continuously in the background.
    The API is a thin, stateless layer on top of the database -
    it doesn't touch Kafka at all. This separation means you could
    swap out the API framework (e.g. Flask -> FastAPI) without
    touching the rest of the pipeline.
---------------------------------------------------------------------
"""

from flask import Flask, jsonify, request
import psycopg2
import psycopg2.extras

# ---------------------------------------------------------------------
# Configuration
# ---------------------------------------------------------------------

# Same PostgreSQL connection settings used by the consumer.
DB_CONFIG = {
    "host": "localhost",
    "port": 5432,
    "dbname": "stock_pipeline",
    "user": "stockuser",
    "password": "stockpass",
}

app = Flask(__name__)


def get_connection():
    """
    Opens a new database connection.

    We open a fresh connection per request rather than sharing one
    connection across requests. For a small project like this,
    that's simple and safe - Flask can handle multiple requests
    concurrently, and database connections aren't thread-safe to
    share casually. (A production app would use a connection pool,
    e.g. via psycopg2.pool or SQLAlchemy.)
    """
    return psycopg2.connect(**DB_CONFIG)


@app.route("/")
def home():
    """
    Simple health-check endpoint. Useful for confirming the API is
    running, and for graders/employers to quickly see what this
    project does.
    """
    return jsonify({
        "message": "Real-Time Stock Pipeline API",
        "endpoints": {
            "/stocks": "List all tracked stock symbols",
            "/stocks/<symbol>": "Recent price history for a symbol",
            "/stocks/<symbol>/latest": "Most recent price for a symbol",
        },
    })


@app.route("/stocks")
def list_stocks():
    """
    Returns the distinct list of stock symbols currently stored in
    the database. Useful for discovering what you can query.
    """
    conn = get_connection()
    cursor = conn.cursor()

    cursor.execute("SELECT DISTINCT symbol FROM stock_prices ORDER BY symbol;")
    rows = cursor.fetchall()

    cursor.close()
    conn.close()

    symbols = [row[0] for row in rows]
    return jsonify({"symbols": symbols})


@app.route("/stocks/<symbol>")
def get_stock_history(symbol):
    """
    Returns the most recent records for a given stock symbol.

    Query parameter:
        ?limit=N - how many records to return (default 20, max 100)

    Example: GET /stocks/AAPL?limit=5
    """
    # Validate and clamp the 'limit' query parameter.
    try:
        limit = int(request.args.get("limit", 20))
    except ValueError:
        limit = 20
    limit = max(1, min(limit, 100))

    conn = get_connection()

    # RealDictCursor returns rows as dictionaries (e.g.
    # {"symbol": "AAPL", "price": 295.63, ...}) instead of plain
    # tuples, which makes it trivial to convert to JSON.
    cursor = conn.cursor(cursor_factory=psycopg2.extras.RealDictCursor)

    cursor.execute(
        """
        SELECT symbol, price, percent_change, moving_average, recorded_at
        FROM stock_prices
        WHERE symbol = %s
        ORDER BY recorded_at DESC
        LIMIT %s
        """,
        (symbol.upper(), limit),
    )
    rows = cursor.fetchall()

    cursor.close()
    conn.close()

    if not rows:
        return jsonify({"error": f"No data found for symbol '{symbol.upper()}'"}), 404

    # Convert datetime objects to ISO strings so they're JSON-serializable.
    for row in rows:
        row["recorded_at"] = row["recorded_at"].isoformat()

    return jsonify({"symbol": symbol.upper(), "count": len(rows), "data": rows})


@app.route("/stocks/<symbol>/latest")
def get_latest_price(symbol):
    """
    Returns only the single most recent record for a given symbol.
    Convenient for dashboards/widgets that just want "the current price".
    """
    conn = get_connection()
    cursor = conn.cursor(cursor_factory=psycopg2.extras.RealDictCursor)

    cursor.execute(
        """
        SELECT symbol, price, percent_change, moving_average, recorded_at
        FROM stock_prices
        WHERE symbol = %s
        ORDER BY recorded_at DESC
        LIMIT 1
        """,
        (symbol.upper(),),
    )
    row = cursor.fetchone()

    cursor.close()
    conn.close()

    if row is None:
        return jsonify({"error": f"No data found for symbol '{symbol.upper()}'"}), 404

    row["recorded_at"] = row["recorded_at"].isoformat()
    return jsonify(row)


if __name__ == "__main__":
    # debug=True auto-reloads the server when code changes, and
    # shows detailed error pages - great for development, but
    # should be turned off in production.
    app.run(host="0.0.0.0", port=5000, debug=True)
