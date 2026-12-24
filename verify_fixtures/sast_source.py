import json


def read_query(raw):
    data = json.loads(raw)
    return data["query"]
