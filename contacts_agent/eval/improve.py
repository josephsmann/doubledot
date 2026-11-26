"""One round of self-improvement, kept only if it helps.

    python3 eval/improve.py [--model MODEL]

1. Baseline: run the agent on the test exports with the current lessons and skills.
2. Learn: run it on the training exports, where it may add lessons and skills.
3. Re-measure on the same test exports.
4. Keep the new lessons and skills only if it passed at least as many test exports
   and needed fewer submissions. Otherwise put the old ones back.

That is 3 + 2 + 3 = 8 agent runs. Each round is appended to eval/history.jsonl.
"""
import argparse
import datetime
import json
import os
import sys

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
from run import LESSONS, Snapshot, run_once  # noqa: E402

TRAIN_SEEDS = [11, 12]        # exports the agent learns from
TEST_SEEDS = [101, 102, 103]  # exports it is only ever measured on
HISTORY = os.path.join(os.path.dirname(os.path.abspath(__file__)), "history.jsonl")


def evaluate(model):
    runs = [run_once(seed, evaluation=True, model=model, verbose=False) for seed in TEST_SEEDS]
    for r in runs:
        print("   ", r)
    return {"passed": sum(r["passed"] for r in runs), "submissions": sum(r["submissions"] for r in runs)}


def main():
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--model")
    args = parser.parse_args()

    before = Snapshot()
    print("Baseline on test exports...")
    baseline = evaluate(args.model)

    print("Learning on training exports...")
    for seed in TRAIN_SEEDS:
        print("   ", run_once(seed, model=args.model, verbose=False))
    print("Lessons now:\n" + open(LESSONS).read())

    print("Re-measuring on test exports...")
    after = evaluate(args.model)

    improved = after["passed"] >= baseline["passed"] and (
        after["passed"] > baseline["passed"] or after["submissions"] < baseline["submissions"])
    if not improved:
        before.restore()
    print(f"baseline {baseline}\nafter    {after}")
    print("Kept the new lessons and skills." if improved else "No improvement: restored the previous lessons and skills.")

    with open(HISTORY, "a") as f:
        f.write(json.dumps({"time": datetime.datetime.now().isoformat(timespec="seconds"),
                            "baseline": baseline, "after": after, "kept": improved}) + "\n")


if __name__ == "__main__":
    main()
