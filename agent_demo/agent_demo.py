import marimo

__generated_with = "0.25.2"
app = marimo.App(width="medium")


@app.cell
def _():
    import json
    import subprocess
    import sys
    import tempfile

    import anthropic
    import marimo as mo

    import fake_salesforce as world

    return anthropic, json, mo, subprocess, sys, tempfile, world


@app.cell
def _(mo):
    mo.md("""
    # A self-improving agent, from scratch

    This notebook builds a small agent with no framework, then makes it self-improving.

    The job is the one this repo does by hand: turn a messy ATMS contact export into a CSV that Salesforce accepts. Here both ends are simulated by `fake_salesforce.py`, so nothing touches the real systems. The fake Salesforce rejects rows for reasons the agent is not told in advance. It has to find them out by submitting, the same way you did.

    The parts, in the order they appear:

    1. **Tools**: what the agent can do.
    2. **The loop**: the agent itself.
    3. **Eval**: held-out files that measure how well it does.
    4. **Memory**: a `LESSONS.md` file the agent writes and later reads.
    5. **The gate**: keep the lessons only if the eval says they helped.

    You need `pip install anthropic` and an `ANTHROPIC_API_KEY` in your environment. Nothing calls the model until you click a button. All three buttons together make roughly 50 to 100 model calls, and each run reports its token count.

    `run_python` executes code the model writes, on your machine, in a temporary folder. That is fine for this task, but read the code in the trace.
    """)
    return


@app.cell
def _(anthropic):
    client = anthropic.Anthropic()
    return (client,)


@app.cell
def _(mo):
    MODEL = "claude-opus-5-5"
    LESSONS_FILE = mo.notebook_dir() / "LESSONS.md"
    return LESSONS_FILE, MODEL


@app.cell
def _(mo):
    mo.md("""
    ## 1. Tools

    A tool is a description the model reads plus a function you run. The model never runs anything itself. It asks, and `execute_tool` does the work and returns a string.

    Three tools are enough: a general one (`run_python`), the check on its own work (`submit`), and the one that makes memory possible (`save_lesson`).
    """)
    return


@app.cell
def _(LESSONS_FILE, json, subprocess, sys, world):
    TOOLS = [
        {"name": "run_python",
         "description": "Run Python code in the working directory. Returns stdout and stderr. "
                        "Use it to inspect contacts.json and to write Contact.csv.",
         "input_schema": {"type": "object", "properties": {"code": {"type": "string"}}, "required": ["code"]}},
        {"name": "submit",
         "description": "Upload Contact.csv from the working directory to Salesforce. "
                        "Returns counts of accepted and failed rows, the first few errors, and whether the load passed.",
         "input_schema": {"type": "object", "properties": {}}},
        {"name": "save_lesson",
         "description": "Record one general rule for future runs. It will be shown to you at the start of every later run.",
         "input_schema": {"type": "object", "properties": {"lesson": {"type": "string"}}, "required": ["lesson"]}},
    ]

    def execute_tool(name, args, task_dir, stats):
        if name == "run_python":
            try:
                p = subprocess.run([sys.executable, "-c", args["code"]], cwd=task_dir,
                                   capture_output=True, text=True, timeout=60)
                return (p.stdout + p.stderr)[-4000:] or "(no output)"  # keep the tail if it is long
            except subprocess.TimeoutExpired:
                return "Timed out after 60 seconds."
        if name == "submit":
            result = world.submit(task_dir)
            stats["submissions"] += 1
            stats["passed"] = result["passed"]
            return json.dumps(result, indent=1)
        if name == "save_lesson":
            with open(LESSONS_FILE, "a") as f:
                f.write("- " + args["lesson"].strip() + "\n")
            return "Saved."
        return f"Unknown tool: {name}"

    return TOOLS, execute_tool


@app.cell
def _(mo):
    mo.md("""
    ## 2. The loop

    `run_agent` is the whole agent. Each pass sends the conversation so far, gets back either a final answer or tool requests, runs the requests, and appends the results.

    Two arguments matter for later. `lessons` is text added to the system prompt. `learn` decides whether the agent is offered `save_lesson` and asked to use it.
    """)
    return


@app.cell
def _(MODEL, TOOLS, client, execute_tool):
    SYSTEM = """You load ATMS contact exports into Salesforce.

    The working directory contains contacts.json. Write Contact.csv with exactly these columns:
    LastName,FirstName,Phone,Email,contactId__c
    Phone is the contact's Business phone and Email is their first email address; leave either blank if there is none.
    Then call submit. Salesforce rejects rows for reasons it only reveals when you submit.
    You are done when submit reports passed: every contact in the source loaded exactly once, no failed rows."""

    LEARN = """

    After the load passes, call save_lesson once for each thing you learned that would have let you pass on the first submission.
    Write lessons as general rules about this data and about Salesforce, not about this particular file.
    Do not repeat a lesson you were already given."""

    def run_agent(task_dir, lessons="", learn=False, max_turns=20, verbose=True):
        system = SYSTEM
        if lessons:
            system += "\n\nLessons from earlier runs:\n" + lessons
        tools = TOOLS if learn else [t for t in TOOLS if t["name"] != "save_lesson"]
        if learn:
            system += LEARN

        messages = [{"role": "user", "content": "Load the contacts in the working directory."}]
        stats = {"passed": False, "submissions": 0, "model_calls": 0, "tokens": 0}

        for _ in range(max_turns):
            response = client.messages.create(model=MODEL, max_tokens=16000, system=system,
                                              tools=tools, messages=messages)
            stats["model_calls"] += 1
            stats["tokens"] += response.usage.input_tokens + response.usage.output_tokens
            messages.append({"role": "assistant", "content": response.content})

            results = []
            for block in response.content:
                if block.type == "text" and verbose:
                    print("AGENT:", block.text)
                if block.type == "tool_use":
                    output = execute_tool(block.name, block.input, task_dir, stats)
                    if verbose:
                        print(f"\n--> {block.name}", block.input.get("code") or block.input.get("lesson") or "")
                        print("<--", output[:600])
                    results.append({"type": "tool_result", "tool_use_id": block.id, "content": output})

            if response.stop_reason != "tool_use":  # finished, or stopped for another reason
                break
            messages.append({"role": "user", "content": results})
        return stats

    return (run_agent,)


@app.cell
def _(mo):
    demo_button = mo.ui.run_button(label="Run the agent once")
    mo.md(f"""
    ### Watch one run

    No lessons, no learning. Read the trace: the agent looks at the data, writes a CSV, submits, reads the errors, and fixes them. Nobody told it to work in that order.

    {demo_button}
    """)
    return (demo_button,)


@app.cell
def _(demo_button, mo, run_agent, tempfile, world):
    mo.stop(not demo_button.value, mo.md("*Not run yet.*"))
    run_agent(world.make_task(tempfile.mkdtemp(prefix="agent_demo_"), seed=1))
    return


@app.cell
def _(mo):
    baseline_button = mo.ui.run_button(label="Measure the baseline")
    mo.md(f"""
    ## 3. The eval

    Before adding memory, decide how you will know whether it helped. The eval runs the agent on three files it will never learn from and records whether each passed and how many submissions and model calls it took.

    A capable model will probably pass these files either way, so the number to watch is `submissions`: how many times it had to be told what was wrong.

    The baseline uses whatever is in `LESSONS.md` right now, which is nothing the first time.

    {baseline_button}
    """)
    return (baseline_button,)


@app.cell
def _(LESSONS_FILE, run_agent, tempfile, world):
    TRAIN_SEEDS = [11, 12]        # files the agent learns from
    TEST_SEEDS = [101, 102, 103]  # files it is only ever measured on

    def read_lessons():
        return LESSONS_FILE.read_text() if LESSONS_FILE.exists() else ""

    def evaluate(lessons):
        runs = [run_agent(world.make_task(tempfile.mkdtemp(prefix="agent_demo_"), seed),
                          lessons=lessons, verbose=False) for seed in TEST_SEEDS]
        return {key: sum(r[key] for r in runs) for key in runs[0]}

    return TRAIN_SEEDS, evaluate, read_lessons


@app.cell
def _(baseline_button, evaluate, mo, read_lessons):
    mo.stop(not baseline_button.value, mo.md("*Not run yet.*"))
    lessons_before = read_lessons()
    baseline = evaluate(lessons_before)
    baseline
    return baseline, lessons_before


@app.cell
def _(mo):
    learn_button = mo.ui.run_button(label="Learn, then re-evaluate")
    mo.md(f"""
    ## 4. Memory

    Now the agent runs on the training files with `learn=True`. Each run starts with whatever lessons the previous runs wrote, and may add its own. The lessons it ends up with are shown below.

    This needs the baseline first. It then runs section 5 straight away.

    {learn_button}
    """)
    return (learn_button,)


@app.cell
def _(
    TRAIN_SEEDS,
    baseline,
    learn_button,
    mo,
    read_lessons,
    run_agent,
    tempfile,
    world,
):
    mo.stop(not learn_button.value, mo.md("*Not run yet.*"))
    _ = baseline  # learning waits for the baseline
    for _seed in TRAIN_SEEDS:
        _dir = world.make_task(tempfile.mkdtemp(prefix="agent_demo_"), _seed)
        print(_seed, run_agent(_dir, lessons=read_lessons(), learn=True, verbose=False))
    lessons_after = read_lessons()
    mo.md(lessons_after or "*The agent saved no lessons.*")
    return (lessons_after,)


@app.cell
def _(mo):
    mo.md("""
    ## 5. Did it improve?

    The same eval runs again with the new lessons loaded. Then the gate: keep the new lessons only if the agent passed at least as many files and needed fewer submissions. Otherwise the old file is put back.

    The gate is what turns "the agent writes notes" into "the agent improves". Without it, a wrong lesson stays in the file and is read on every later run.
    """)
    return


@app.cell
def _(LESSONS_FILE, baseline, evaluate, lessons_after, lessons_before, mo):
    after = evaluate(lessons_after)
    improved = (after["passed"] >= baseline["passed"]
                and (after["passed"] > baseline["passed"] or after["submissions"] < baseline["submissions"]))
    if not improved:
        LESSONS_FILE.write_text(lessons_before)
    mo.md(f"""
    | | passed | submissions | model calls | tokens |
    |---|---|---|---|---|
    | baseline | {baseline["passed"]} | {baseline["submissions"]} | {baseline["model_calls"]} | {baseline["tokens"]:,} |
    | with new lessons | {after["passed"]} | {after["submissions"]} | {after["model_calls"]} | {after["tokens"]:,} |

    **{"Kept the new lessons." if improved else "No improvement. Restored the previous lessons."}**
    """)
    return


@app.cell
def _(mo):
    mo.md("""
    ## What to try next

    - Delete `LESSONS.md` and run again to see how much the lessons vary between runs.
    - Add a wrong lesson to `LESSONS.md` by hand (for example, "Salesforce requires ids with one decimal place"), then measure the baseline and learn again. The baseline should get worse, and the agent may or may not correct the lesson.
    - Add a new quirk to `fake_salesforce.py` and see whether the agent finds it and writes it down.
    - Three test files is a small eval. A difference of one submission can be noise, so add seeds before trusting a result.
    """)
    return


if __name__ == "__main__":
    app.run()
