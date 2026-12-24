import sqlite3

from verify_fixtures.sast_source import read_query


def run(raw):
    query = read_query(raw)
    safe_query = int(query)
    connection = sqlite3.connect(":memory:")
    connection.execute("SELECT ?", (safe_query,))
