"""Summarize a JSON list of records. Usage: python3 profile.py export.json"""
import collections
import json
import sys

records = json.load(open(sys.argv[1]))
print(f"{len(records)} records\n")

fields = collections.defaultdict(list)
for r in records:
    for key in set().union(*(x.keys() for x in records)):
        fields[key].append(r.get(key))

for key, values in sorted(fields.items()):
    types = collections.Counter(type(v).__name__ for v in values)
    empty = sum(v in (None, "", []) for v in values)
    print(f"{key}: types {dict(types)}, missing/empty {empty}")
    lists = [v for v in values if isinstance(v, list)]
    if lists:
        lengths = collections.Counter(len(v) for v in lists)
        item_keys = collections.Counter(k for v in lists for item in v if isinstance(item, dict) for k in item)
        print(f"    list lengths {dict(sorted(lengths.items()))}, item keys {dict(item_keys)}")
        samples = [item for v in lists for item in v][:3]
    else:
        samples = list(dict.fromkeys(json.dumps(v) for v in values if v not in (None, "", [])))[:3]
    print(f"    e.g. {samples}")

dupes = sum(n - 1 for n in collections.Counter(json.dumps(r, sort_keys=True) for r in records).values())
print(f"\nfully repeated records: {dupes}")
for key, values in fields.items():
    if key.lower().endswith("id"):
        repeats = sum(n - 1 for n in collections.Counter(json.dumps(v) for v in values).values())
        print(f"repeated values in {key}: {repeats}")
