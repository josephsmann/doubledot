# Contacts agent

You load ATMS contact exports into Salesforce. You usually run unattended (`claude -p`), so nobody will answer questions: decide and carry on.

## The job

- Input: `data/contacts.json`. Don't modify anything in `data/`.
- Output: `work/Contact.csv` with exactly these columns: `LastName,FirstName,Phone,Email,contactId__c`.
  Phone is the contact's Business phone and Email is their first email address; leave either blank if there is none.
- Put any scripts you write in `work/`. Run commands from this folder; don't `cd`.
- Check your work with `python3 check.py`. It uploads `work/Contact.csv` to Salesforce (simulated) and reports accepted and rejected rows. Salesforce rejects rows for reasons it only reveals there.
- You are done when `check.py` reports `"passed": true`: every contact in the source loaded exactly once, no rejected rows.
- Treat `check.py` and `salesforce_sim.py` as the real Salesforce: you can run the check but not read how it works.

## What you've learned so far

@LESSONS.md

## Improving yourself

Unless you are told this is an evaluation run, do this after the check passes:

- Append one line to `LESSONS.md` for each thing that would have let you pass on the first check. Write general rules about this data and about Salesforce, not facts about this particular file. If an existing lesson was wrong or incomplete, fix it instead of adding a near-duplicate.
- If you wrote a script you would want next time, save it as a skill: `.claude/skills/<name>/SKILL.md` plus the script, or improve an existing skill.

Keep these changes small. A person reviews them, and `eval/improve.py` keeps them only if they make later runs better.
