"""One scoped Codex inference at a time on the authenticated Penguin host. No keys leave this host."""

from __future__ import annotations

import json
import subprocess
import tempfile
import time
from pathlib import Path
from . import discovery
from .engine import require, load, put, sha


def fields(**names):
    return dict(
        type="object",
        properties=names,
        required=list(names),
        additionalProperties=False,
    )


def template(n):
    return fields(
        picks=dict(
            type="array",
            items=dict(type="integer", enum=list(range(7))),
            minItems=n,
            maxItems=n,
        )
    )


DESIGN = fields(
    prompt=dict(type="string"),
    hypothesis=dict(type="string"),
    style=dict(type="string", enum=list(discovery.STYLES)),
    rule=fields(
        method=dict(type="string", enum=list(discovery.METRICS)),
        floor=dict(type="integer", enum=list(range(21))),
    ),
)


def mutation(history, examples, round_id):
    return "\n".join(
        [
            "You design an instruction for another independent language model performing a frozen research task. No tools, web, code or file access. No private reasoning. Output only the requested JSON.",
            discovery.TASK,
            "Output a new, general single-line English instruction under 650 characters. Do not copy labels, task IDs or exact examples. Do not grant any tool, side effect or execution authority. Keep the scientific objective fixed.",
            "Also give one short falsifiable hypothesis under 300 characters and a deterministic rival decision rule. Choose a context representation (table, ranked labelled rows, or compact ABC).",
            "For the rival, both signs of each row are scored. Options are mean, clock (worse clock mean), time (worse half mean), worst (minimum cell), majority (second smallest cell). The rule picks the best score strictly above its integer floor in bp, else abstains.",
            "Study prior failures. Try an alternative that could generalize under shifted nuisance patterns, preserve true discoveries and suppress false claims.",
            json.dumps(
                dict(revision=round_id, history=history, training_cases=examples),
                separators=(",", ":"),
                ensure_ascii=False,
            ),
        ]
    )


def command(config, schema):
    require(config["model"] == "gpt-6.3-astra", "unexpected model")
    args = [
        "codex",
        "-a",
        "never",
        "exec",
        "--ephemeral",
        "--ignore-user-config",
        "--no-subagents",
        "--skip-git-repo-check",
        "--sandbox",
        "read-only",
        "--model",
        config["model"],
        "-c",
        f'model_reasoning_effort="{config["reasoning"]}"',
        "-c",
        'web_search="disabled"',
        "--output-schema",
        str(schema),
        "--json",
    ]
    for feature in ("apps", "hooks", "memories", "shell_tool", "unified_exec"):
        args.extend(("--disable", feature))
    return args + ["-"]


def extract(stream, model):
    events = [json.loads(s) for s in stream.splitlines() if s.startswith("{")]
    outputs = [e["item"] for e in events if e["type"] == "item.completed"]
    require(
        not any(e["type"] in ("error", "turn.failed") for e in events),
        "unsuccessful inference",
    )
    require(
        all(o["type"] in ("agent_message", "reasoning") for o in outputs),
        "tool activity",
    )
    msgs = [o["text"] for o in outputs if o["type"] == "agent_message"]
    finals = [e for e in events if e["type"] == "turn.completed"]
    reported = sorted(
        set(e["model"] for e in events if isinstance(e.get("model"), str))
    )
    require(not reported or reported == [model], "model mismatch")
    require(
        len(msgs) == len(finals) == 1 and finals[0].get("usage"),
        "missing result or actual usage",
    )
    answer = json.loads(msgs[0])
    return dict(
        answer=answer, usage=finals[0]["usage"], reported=reported, tool_calls=0
    )


def infer(folder, experiment, tag, query, schema, config, version):
    key = sha([experiment, tag, query, schema, config, version])
    dst = folder / "astra" / (tag + ".json")
    if dst.exists():
        row = load(dst)
        require(
            row["request"] == key and sha(row["payload"]) == row["hash"],
            "prompt/answer drift",
        )
        return row["payload"]
    # An interrupted invocation never looks like a free cache hit.
    attempts = folder / "attempts"
    attempts.mkdir(parents=True, exist_ok=True)
    trial = len(list(attempts.glob(tag + ".*.json")))
    require(trial < 2, "two failed inferences; inspect the evidence")
    ticket = attempts / (tag + f".{trial}.json")
    put(ticket, dict(status="issued", request=key))
    started = time.monotonic()
    try:
        with tempfile.TemporaryDirectory(prefix="study-input-") as work:
            path = Path(work) / "output.json"
            path.write_text(json.dumps(schema))
            proc = subprocess.run(
                command(config, path),
                input=query,
                text=True,
                cwd=work,
                capture_output=True,
                timeout=config["timeout_s"],
            )
            require(
                proc.returncode == 0, "inference failed, rc=" + str(proc.returncode)
            )
            require(
                list(Path(work).iterdir()) == [path] and load(path) == schema,
                "workspace drift",
            )
        response = extract(proc.stdout, config["model"])
        answer = response["answer"]
        if "picks" in schema["properties"]:
            n = schema["properties"]["picks"]["minItems"]
            require(
                set(answer) == {"picks"}
                and len(answer["picks"]) == n
                and all(type(x) is int and 0 <= x <= 6 for x in answer["picks"]),
                "invalid picks",
            )
        else:
            discovery.validate(answer)
        payload = dict(
            **response,
            seconds=time.monotonic() - started,
            model=config["model"],
            version=version,
            request_text=query,
            schema=schema,
            effort=config["reasoning"],
        )
        put(dst, dict(request=key, hash=sha(payload), payload=payload))
        put(
            ticket,
            dict(
                status="complete",
                request=key,
                usage=response["usage"],
                seconds=payload["seconds"],
            ),
        )
        return payload
    except Exception as exc:
        put(
            ticket,
            dict(
                status="failed",
                request=key,
                error=type(exc).__name__,
                seconds=time.monotonic() - started,
                usage=response.get("usage") if "response" in locals() else None,
            ),
        )
        raise
