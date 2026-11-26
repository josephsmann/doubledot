---
name: profile-export
description: Summarize a JSON export (a list of records) before transforming it - field types, missing values, odd values, duplicates. Use before writing code that reads an unfamiliar export.
---

Run:

```
python3 .claude/skills/profile-export/profile.py data/contacts.json
```

It prints, for each field, the types seen, how many records are missing it or have it empty, and a few sample values, then counts fully repeated records and repeated values in fields whose name ends in `Id`. Nested lists are summarized by length and by the keys of their items.

Read the output for anything that would break a strict importer: mixed types, missing required values, repeats, values that don't look like the rest.
