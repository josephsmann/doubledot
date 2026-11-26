"""Upload work/Contact.csv to the simulated Salesforce and print what it says.

Exit code 0 means the load passed. Every call is logged to work/check_log.jsonl,
which is how run.py counts how many attempts the agent needed.
"""
import json
import os
import sys

import salesforce_sim

HERE = os.path.dirname(os.path.abspath(__file__))
WORK = os.path.join(HERE, "work")

result = salesforce_sim.submit(os.path.join(WORK, "Contact.csv"), os.path.join(HERE, "data", "contacts.json"))
os.makedirs(WORK, exist_ok=True)
with open(os.path.join(WORK, "check_log.jsonl"), "a") as f:
    f.write(json.dumps(result) + "\n")
print(json.dumps(result, indent=1))
sys.exit(0 if result["passed"] else 1)
