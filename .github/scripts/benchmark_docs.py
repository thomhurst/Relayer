#!/usr/bin/env python3
"""Write the measured results of one benchmark workflow run as a documentation partial.

Each kind owns one `website/docs/benchmarks/_<kind>.md` file, which the documentation pages import.
"""

import argparse
import csv
import json
import math
from pathlib import Path
import re


# Rows appear in this order, not ranked.
LIBRARIES = {
    "native": "RabbitMQ.Client (native)",
    "relayer": "Relayer",
    "brighter": "Brighter (gateway only)",
    "cap": "CAP",
    "masstransit": "MassTransit",
    "rebus": "Rebus",
    "wolverine": "Wolverine",
}
PACKAGES = (
    "RabbitMQ.Client", "MassTransit.RabbitMQ", "Rebus.RabbitMq", "WolverineFx.RabbitMQ",
    "Paramore.Brighter.MessagingGateway.RMQ.Async", "DotNetCore.CAP.RabbitMQ",
)
# Column heading and the metric in ranges.csv it shows.
COMPARISONS = {
    "confirmed-send": (
        ("p50 (µs)", "p50Us"), ("p95 (µs)", "p95Us"), ("p99 (µs)", "p99Us"),
        ("Allocated per send (B)", "allocatedBytesPerSend"), ("First confirm (ms)", "firstConfirmMs"),
    ),
    "rabbitmq-receive": (
        ("p50 (µs)", "p50Us"), ("p95 (µs)", "p95Us"), ("p99 (µs)", "p99Us"),
        ("Allocated per receive (B)", "allocatedBytesPerReceive"), ("First handler (ms)", "firstHandlerMs"),
    ),
    "rabbitmq-outbox": (
        ("Commit p50 (µs)", "commitP50Us"), ("Commit p99 (µs)", "commitP99Us"),
        ("Delivery p50 (µs)", "deliveryP50Us"), ("Delivery p99 (µs)", "deliveryP99Us"),
        ("Allocated per send (B)", "allocatedBytesPerSend"), ("First delivery (ms)", "firstDeliveryMs"),
    ),
}
KINDS = (*COMPARISONS, "performance", "nats")


def number(value):
    value = float(value)
    if not math.isfinite(value) or value < 0:
        raise ValueError(f"Invalid measurement: {value}")
    return value


def count(value):
    return f"{number(value):,.0f}"


def duration(nanoseconds):
    value = number(nanoseconds)
    for unit in ("ns", "µs"):
        if value < 1000:
            return f"{value:,.2f} {unit}"
        value /= 1000
    return f"{value:,.2f} ms"


def cell(text):
    """Escape text that Markdown tables or MDX would interpret."""
    return re.sub(r"([\\|<>{}*_`\[\]])", r"\\\1", " ".join(str(text).split()))


def table(headers, rows):
    lines = ["| " + " | ".join(headers) + " |", "| --- |" + " ---: |" * (len(headers) - 1)]
    lines += ["| " + " | ".join(row) + " |" for row in rows]
    return "\n".join(lines)


def comparison(kind, results):
    measured = {}
    with (results / "ranges.csv").open(encoding="utf-8-sig", newline="") as file:
        for row in csv.DictReader(file):
            name = row.get("sender") or row.get("receiver")
            measured.setdefault(name, {})[row["metric"]] = row
    if "relayer" not in measured or measured.keys() - LIBRARIES.keys():
        raise ValueError(f"Unexpected libraries in {kind}: {list(measured)}")

    columns = COMPARISONS[kind]
    rows = []
    for name in (name for name in LIBRARIES if name in measured):
        metrics = measured[name]
        rate = metrics["messagesPerSecond"]
        rows.append([
            LIBRARIES[name],
            f"{count(rate['median'])} ({count(rate['minimum'])}–{count(rate['maximum'])})",
            *(count(metrics[metric]["median"]) for _, metric in columns),
        ])

    host = (results / "host.txt").read_text(encoding="utf-8")
    processor = re.search(r"^Model name:\s*(.+)$", host, re.MULTILINE)
    packages = (results / "packages.txt").read_text(encoding="utf-8")
    resolved = dict(re.findall(r"^ *> (\S+) +\S+ +(\S+) *$", packages, re.MULTILINE))
    versions = ", ".join(f"{package} {resolved[package]}" for package in PACKAGES if package in resolved)
    notes = "Each value is the median of three fresh processes."
    if versions:
        notes += f" Packages: {cell(versions)}."
    body = table(["Library", "Messages/s (min–max)", *(heading for heading, _ in columns)], rows)
    return body + "\n\n" + notes, processor[1] if processor else "an unrecorded processor"


def benchmark_dotnet(kind, results):
    folder = results / ("performance-results/candidate" if kind == "performance" else "nats-results")
    rows = []
    processors = set()
    for path in sorted(folder.rglob("*-report-full*.json")):
        report = json.loads(path.read_text(encoding="utf-8"))
        processors.add(report["HostEnvironmentInfo"]["ProcessorName"])
        for benchmark in report["Benchmarks"]:
            statistics = benchmark["Statistics"]
            if not statistics:
                raise ValueError(f"{benchmark['FullName']} has no measurements.")
            name = f"{benchmark['Type']}.{benchmark['Method']}"
            if benchmark["Parameters"]:
                name += f" ({benchmark['Parameters'].replace('&', ', ')})"
            memory = benchmark.get("Memory")
            rows.append([
                cell(name),
                duration(statistics["Mean"]),
                "± " + duration(statistics["ConfidenceInterval"]["Margin"]),
                count(memory["BytesAllocatedPerOperation"]) if memory else "Not measured",
            ])
    if not rows:
        raise ValueError(f"No BenchmarkDotNet reports under {folder}.")
    headers = ["Benchmark", "Mean", "Error", "Allocated per operation (B)"]
    return table(headers, rows), ", ".join(sorted(processors))


def render(kind, results, commit, date, run_url):
    if not re.fullmatch(r"[0-9a-f]{40}", commit):
        raise ValueError(f"Not a full commit SHA: {commit}")
    body, processor = (comparison if kind in COMPARISONS else benchmark_dotnet)(kind, results)
    repository = run_url.split("/actions/")[0]
    return (
        "{/* Generated by .github/scripts/benchmark_docs.py. Do not edit. */}\n\n"
        f"Measured on {date} at commit [`{commit[:8]}`]({repository}/commit/{commit}) "
        f"on {cell(processor)} ([workflow run]({run_url})).\n\n"
        f"{body}\n"
    )


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("kind", choices=KINDS)
    parser.add_argument("--results", type=Path, required=True)
    parser.add_argument("--commit", required=True)
    parser.add_argument("--date", required=True)
    parser.add_argument("--run-url", required=True)
    parser.add_argument("--output-directory", type=Path, default=Path("website/docs/benchmarks"))
    args = parser.parse_args()
    content = render(args.kind, args.results, args.commit, args.date, args.run_url)
    args.output_directory.mkdir(parents=True, exist_ok=True)
    (args.output_directory / f"_{args.kind}.md").write_text(content, encoding="utf-8")


if __name__ == "__main__":
    main()
