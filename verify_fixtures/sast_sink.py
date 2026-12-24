import sqlite3

from verify_fixtures.sast_source import read_query


def run(raw):
    query = read_query(raw)
    connection = sqlite3.connect(":memory:")
    connection.execute(query)
