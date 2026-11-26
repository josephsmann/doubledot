"""Run the contacts agent once on a freshly generated export.

    python3 run.py                 # seed 1, may update LESSONS.md and skills
    python3 run.py --seed 7
    python3 run.py --evaluation    # measure only: lessons and skills are left unchanged

This calls `claude -p` in this folder, so Claude Code picks up CLAUDE.md,
LESSONS.md, .claude/settings.json and .claude/skills/ from here. It uses your
Claude login, not an API key: ANTHROPIC_API_KEY is removed from the environment
of the claude process unless you pass --use-api-key.
"""
import argparse
import json
import os
import shutil
import subprocess
import tempfile

import salesforce_sim

HERE = os.path.dirname(os.path.abspath(__file__))
WORK = os.path.join(HERE, "work")
DATA = os.path.join(HERE, "data")
LESSONS = os.path.join(HERE, "LESSONS.md")
SKILLS = os.path.join(HERE, ".claude", "skills")

TASK = "Load data/contacts.json into Salesforce, following CLAUDE.md."
EVAL_NOTE = "This is an evaluation run. Do not edit LESSONS.md or anything under .claude/."


class Snapshot:
    """Copies LESSONS.md and the skills folder so they can be put back exactly."""

    def __init__(self):
        self.dir = tempfile.mkdtemp(prefix="contacts_agent_snapshot_")
        shutil.copy2(LESSONS, self.dir)
        shutil.copytree(SKILLS, os.path.join(self.dir, "skills"))

    def restore(self):
        shutil.copy2(os.path.join(self.dir, "LESSONS.md"), LESSONS)
        shutil.rmtree(SKILLS)
        shutil.copytree(os.path.join(self.dir, "skills"), SKILLS)


def run_once(seed, evaluation=False, model=None, use_api_key=False, verbose=True):
    shutil.rmtree(WORK, ignore_errors=True)
    os.makedirs(WORK)
    salesforce_sim.make_task(DATA, seed)

    cmd = ["claude", "-p", TASK, "--output-format", "json",
           # anything not allowed in .claude/settings.json is refused, not asked about
           "--permission-mode", "dontAsk"]
    if evaluation:
        cmd += ["--append-system-prompt", EVAL_NOTE]
    if model:
        cmd += ["--model", model]
    env = dict(os.environ)
    if not use_api_key:
        env.pop("ANTHROPIC_API_KEY", None)

    snapshot = Snapshot() if evaluation else None
    proc = subprocess.run(cmd, cwd=HERE, env=env, capture_output=True, text=True, timeout=1800)
    if snapshot:
        snapshot.restore()  # don't rely on the agent obeying EVAL_NOTE

    try:
        out = json.loads(proc.stdout)
    except json.JSONDecodeError:
        out = {"is_error": True, "result": (proc.stdout + proc.stderr)[-2000:]}

    log_path = os.path.join(WORK, "check_log.jsonl")
    checks = open(log_path).read().splitlines() if os.path.exists(log_path) else []
    # Judge the final CSV ourselves rather than trusting the agent's last check.
    final = salesforce_sim.submit(os.path.join(WORK, "Contact.csv"), os.path.join(DATA, "contacts.json"))

    stats = {
        "seed": seed,
        "passed": final["passed"],
        "submissions": len(checks),
        "turns": out.get("num_turns"),
        "minutes": round(out.get("duration_ms", 0) / 60000, 1),
        "error": bool(out.get("is_error")),
        "session_id": out.get("session_id"),
    }
    if verbose:
        print(out.get("result", ""))
        print(json.dumps(stats, indent=1))
    return stats


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--seed", type=int, default=1)
    parser.add_argument("--evaluation", action="store_true")
    parser.add_argument("--model")
    parser.add_argument("--use-api-key", action="store_true")
    args = parser.parse_args()
    run_once(args.seed, args.evaluation, args.model, args.use_api_key)
