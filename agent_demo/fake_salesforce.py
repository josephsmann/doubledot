"""The "world" the demo agent works in: messy ATMS-style contact exports and a
stand-in for Salesforce that rejects bad rows.

Nothing here talks to the real ATMS or Salesforce. The quirks are modelled on
bugs from this repo's history (semicolon-joined emails, ids with decimals,
repeated contacts, missing last names) so the agent has something real to learn.
The agent is not told these rules; it only sees the errors `submit` returns.
"""
import csv
import json
import os
import random
import re

COLUMNS = ["LastName", "FirstName", "Phone", "Email", "contactId__c"]
EMAIL_RE = re.compile(r"^[A-Za-z0-9._%+-]+@[A-Za-z0-9.-]+\.[A-Za-z]{2,}$")

FIRST = ["Pam", "Don", "Aiyana", "Wei", "Fatima", "Lars", 'Anne "Annie"', "Jean-Luc", "Priya", "Tom"]
LAST = ["Jenkins", "O'Brien", "Smith, Jr.", "Nguyen", "Cardinal", "MacDonald", "Okafor", "Lee", "Dubois", "Singh"]
DOMAINS = ["blackgold.ca", "example.org", "prairie.net", "mail.example.com"]


def make_task(task_dir, seed, n=40):
    """Write a messy contacts.json into task_dir. Same seed, same file."""
    rng = random.Random(seed)
    os.makedirs(task_dir, exist_ok=True)
    records = []
    for i in range(n):
        first, last = rng.choice(FIRST), rng.choice(LAST)
        user = re.sub(r"[^a-z]", "", (first + last).lower())
        email = f"{user}{i}@{rng.choice(DOMAINS)}"
        contact_id = rng.randint(1000, 99999) * 100 + i  # unique per record
        quirk = rng.random()
        if quirk < 0.15:    # two addresses jammed into one field
            email = f"{email};{user}.alt@{rng.choice(DOMAINS)}"
        elif quirk < 0.22:  # not an email at all
            email = "no email on file"
        records.append({
            # some ids come out of the export as floats
            "contactId": float(contact_id) if rng.random() < 0.3 else contact_id,
            "firstName": first,
            "lastName": None if rng.random() < 0.12 else last,
            "emails": [{"emailType": "Primary", "address": email}] if rng.random() > 0.1 else [],
            "phones": [
                {"phoneType": "Home", "phoneNumber": f"780-555-{rng.randint(0, 9999):04d}"},
                {"phoneType": "Business", "phoneNumber": f"403-555-{rng.randint(0, 9999):04d}"},
            ][: rng.randint(0, 2)],
        })
    for r in rng.sample(records, 4):  # the same contact exported more than once
        records.extend([dict(r)] * rng.randint(1, 2))
    rng.shuffle(records)
    with open(os.path.join(task_dir, "contacts.json"), "w") as f:
        json.dump(records, f, indent=1)
    return task_dir


def submit(task_dir, csv_name="Contact.csv"):
    """Pretend to bulk-upload task_dir/Contact.csv. Returns what Salesforce would say.

    `passed` is True only when every contact in contacts.json was accepted
    exactly once and no row was rejected.
    """
    path = os.path.join(task_dir, csv_name)
    if not os.path.exists(path):
        return {"passed": False, "error": f"{csv_name} not found in the working directory"}
    with open(path, newline="") as f:
        reader = csv.DictReader(f)
        if reader.fieldnames != COLUMNS:
            return {"passed": False,
                    "error": f"InvalidBatch: header must be exactly {','.join(COLUMNS)}; got {reader.fieldnames}"}
        rows = list(reader)

    accepted, failed = set(), []
    for line, row in enumerate(rows, start=2):
        cid, email = row["contactId__c"] or "", row["Email"] or ""
        if not (row["LastName"] or "").strip():
            err = "REQUIRED_FIELD_MISSING:Required fields are missing: [LastName]"
        elif not re.fullmatch(r"\d+", cid):
            err = f"INVALID_TYPE_ON_FIELD_IN_RECORD:contactId__c: value not of required type: {cid}"
        elif email and not EMAIL_RE.match(email):
            err = f"INVALID_EMAIL_ADDRESS:Email: invalid email address: {email}"
        elif cid in accepted:
            err = f"DUPLICATE_VALUE:duplicate external id specified: {cid}"
        else:
            accepted.add(cid)
            continue
        failed.append({"line": line, "error": err})

    with open(os.path.join(task_dir, "contacts.json")) as f:
        expected = {str(int(r["contactId"])) for r in json.load(f)}
    missing = expected - accepted
    return {
        "passed": not failed and not missing and accepted == expected,
        "rows_accepted": len(accepted),
        "rows_failed": len(failed),
        "contacts_in_source_not_loaded": len(missing),
        "first_failures": failed[:8],
    }
