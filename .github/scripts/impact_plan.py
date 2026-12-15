"""Adapt TUnit Impact's repository plan to one prebuilt MTP framework leg."""

import json
import os
from pathlib import Path
import subprocess
import sys
import xml.etree.ElementTree as ET


SOLUTION = Path("Relayer.slnx")
FILTER = Path(".artifacts/impact.slnf")
HOST = "tests/Relayer.Architecture.Tests/bin/Release/{framework}/Relayer.Architecture.Tests.dll"


# Default new suites to the pinned Docker daemon until their requirements are known.
IN_MEMORY = {
    "Relayer.Architecture.Tests", "Relayer.AspNetCore.Tests", "Relayer.Conformance.Tests",
    "Relayer.Kafka.Serialization.Avro.Tests", "Relayer.Sagas.Tests", "Relayer.Serialization.MessagePack.Tests",
    "Relayer.Serialization.Protobuf.Tests", "Relayer.SourceGenerators.Tests", "Relayer.Testing.Tests",
    "Relayer.Tracing.Tests",
}


def selected_projects(plan, solution, framework):
    # The list includes non-test projects for AOT routing. MTP needs only
    # runnable test projects for this framework from the same evaluation.
    selected = set()
    if not isinstance(plan, list):
        raise ValueError("Expected an Impact project list")
    for entry in plan:
        if entry["version"] != 1 or entry["confidence"] == "fallback":
            raise ValueError(entry["reason"])
        project = entry["project"]
        if not isinstance(project, str) or not isinstance(entry["buildOnly"], bool):
            raise ValueError("Malformed Impact entry")
        if project not in solution:
            if entry["isTest"] or not project.startswith("benchmarks/"):
                raise ValueError(f"Unexpected project outside solution: {project}")
            continue
        if entry["isTest"] != project.endswith(".Tests.csproj"):
            raise ValueError(f"Unexpected test classification: {project}")
        # The full Release build already covered build-only entries.
        targets = entry["targetFrameworks"]
        if not isinstance(targets, list) or not targets or not set(targets) <= {"*", "net10.0", "net11.0"}:
            raise ValueError(f"Unexpected target frameworks for {project}")
        if not entry["buildOnly"] and ("*" in targets or framework in targets):
            selected.add(project)
    return selected


def plan_for_pull_request(base, framework):
    command = ["dotnet", HOST.format(framework=framework), "impact", "--configuration", "Release"]
    subprocess.run([*command, "--action", "validate"], check=True)
    try:
        result = subprocess.run(
            [*command, "--action", "list", "--base", base, "--json"],
            check=True, stdout=subprocess.PIPE, text=True, timeout=180,
        )
        solution = {node.attrib["Path"] for node in ET.parse(SOLUTION).iter("Project")}
        return selected_projects(json.loads(result.stdout), solution, framework)
    except (subprocess.SubprocessError, ValueError, TypeError, KeyError) as error:
        print(f"::warning::Running the full suite because Impact could not narrow the plan ({error})")
        return None


def write_plan(selected, output, target=FILTER):
    full = selected is None
    tests = sorted(p for p in selected or () if p.endswith(".Tests.csproj"))
    if not full:
        target.parent.mkdir(parents=True, exist_ok=True)
        target.write_text(json.dumps({"solution": {"path": str(SOLUTION.resolve()), "projects": tests}}))
        print("Selected test projects:", *tests, sep="\n")
    names = {Path(p).stem for p in selected or ()}

    def needs(*projects):
        return full or not names.isdisjoint(projects)

    flags = {
        "tests": full or bool(tests),
        "docker": needs("Relayer.GooglePubSub.AotSmoke") or any(Path(p).stem not in IN_MEMORY for p in tests),
        "aot": needs("Relayer.AotSmoke"),
        "http": needs("Relayer.AspNetCore.AotSmoke"),
        "pubsub": needs("Relayer.GooglePubSub.AotSmoke"),
        "kafka": needs("Relayer.Kafka.Tests", "Relayer.Outbox.PostgreSql.Tests"),
        "postgres": needs("Relayer.Outbox.PostgreSql.Tests"),
        "mssql": needs("Relayer.Outbox.SqlServer.Tests", "Relayer.Tests"),
        "mysql": needs("Relayer.Outbox.MySql.Tests"),
        "rabbitmq": needs("Relayer.RabbitMQ.Streams.Tests", "Relayer.Tests"),
        "emulator": needs("Relayer.GooglePubSub.Tests", "Relayer.GooglePubSub.AotSmoke"),
        "proxy": needs("Relayer.GooglePubSub.Tests", "Relayer.Tests"),
    }
    print(f"solution={SOLUTION if full else target}", file=output)
    for key, enabled in flags.items():
        print(f"{key}={str(enabled).lower()}", file=output)


if __name__ == "__main__":
    base = os.environ.get("IMPACT_BASE")
    selection = plan_for_pull_request(base, sys.argv[1]) if base else None
    with open(os.environ["GITHUB_OUTPUT"], "a") as outputs:
        write_plan(selection, outputs)
