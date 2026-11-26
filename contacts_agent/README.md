# contacts_agent

An agent that is just a folder. Claude Code runs it; this folder is what makes it *this* agent. It loads messy ATMS contact exports into a simulated Salesforce and gets better at it over time.

| File | What it is |
|---|---|
| `CLAUDE.md` | Standing instructions: the job, how to check its work, how to improve itself. |
| `LESSONS.md` | What it has learned. The agent writes this; `CLAUDE.md` loads it into every run. |
| `.claude/settings.json` | What it may do unattended: read anything, write under `work/`, edit `LESSONS.md` and its skills, run `python3`. Everything else is refused. |
| `.claude/skills/profile-export/` | A reusable procedure: summarize an export before transforming it. The agent may add more skills. |
| `check.py` | How it knows it succeeded: uploads `work/Contact.csv` and reports rejected rows. |
| `salesforce_sim.py` | The simulated world: generates messy exports and plays Salesforce. The agent is told not to read it. |
| `run.py` | One run: generates an export into `data/`, then calls `claude -p` in this folder. |
| `eval/improve.py` | One round of self-improvement: measure, learn, re-measure, keep the changes only if they helped. |

## Running it

You need Claude Code installed and logged in with your Claude account (run `claude` once and sign in). No API key: `run.py` removes `ANTHROPIC_API_KEY` from the agent's environment so your subscription is used.

```bash
cd contacts_agent
python3 run.py              # one run on export seed 1; may add lessons
python3 run.py --seed 7     # a different export
python3 eval/improve.py     # a full round: 8 runs, a few minutes each
```

After a run, `git diff LESSONS.md .claude/skills` shows what the agent changed about itself. To see everything it did, resume the run interactively with the `session_id` it prints: `claude --resume <session_id>`.

Runs count against your plan's usage limits, the same as using Claude Code yourself.

## If everything is denied

`run.py` uses `--permission-mode dontAsk`, so anything not allowed in `.claude/settings.json` is refused rather than asked about. If the agent reports that writes or `python3` were denied, open `claude` in this folder and run `/permissions` to see which rules loaded. Settings at a higher level (your organization's managed settings, or a cloud session the agent runs inside) can override the folder's rules.

## Being honest about the simulation

`check.py` can be read by anything that can run Python, so "don't read it" is an instruction, not a lock. A real Salesforce wouldn't have that problem. For an eval you trust, keep the checker out of the agent's reach.
