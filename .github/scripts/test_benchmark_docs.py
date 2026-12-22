import json
from pathlib import Path
import tempfile
import unittest

import benchmark_docs as docs


ROOT = Path(__file__).resolve().parents[2]
SHA = "a" * 40
RUN = "https://github.com/thomhurst/Relayer/actions/runs/1"


class BenchmarkDocsTests(unittest.TestCase):
    def setUp(self):
        temporary = tempfile.TemporaryDirectory()
        self.addCleanup(temporary.cleanup)
        self.results = Path(temporary.name)

    def write_comparison(self, kind, names, median="1234.4"):
        label = "receiver" if kind == "rabbitmq-receive" else "sender"
        lines = [f'"{label}","metric","minimum","median","maximum"']
        for name in names:
            for metric in ("messagesPerSecond", *(metric for _, metric in docs.COMPARISONS[kind])):
                lines.append(f'"{name}","{metric}","1000","{median}","2000"')
        (self.results / "ranges.csv").write_text("\n".join(lines), encoding="utf-8")
        (self.results / "host.txt").write_text("Model name:      Test CPU\n", encoding="utf-8")
        (self.results / "packages.txt").write_text(
            "   > RabbitMQ.Client      7.3.0      7.3.0   \n   > Cronos      0.11.0   \n", encoding="utf-8")

    def render(self, kind):
        return docs.render(kind, self.results, SHA, "2026-12-22", RUN)

    def test_comparisons_list_native_then_relayer_with_provenance(self):
        for kind in docs.COMPARISONS:
            with self.subTest(kind=kind):
                self.write_comparison(kind, ("masstransit", "relayer", "native"))
                page = self.render(kind)
                self.assertLess(page.index("| RabbitMQ.Client (native) |"), page.index("| Relayer |"))
                self.assertLess(page.index("| Relayer |"), page.index("| MassTransit |"))
                self.assertIn("1,234 (1,000–2,000)", page)
                self.assertIn(f"/commit/{SHA}", page)
                self.assertIn("on Test CPU", page)
                self.assertIn("Packages: RabbitMQ.Client 7.3.0.", page)

    def test_unusable_comparisons_are_rejected(self):
        for names, median in ((("native",), "1"), (("relayer", "unknown"), "1"), (("relayer",), "NaN")):
            with self.subTest(names=names, median=median):
                self.write_comparison("confirmed-send", names, median)
                with self.assertRaises(ValueError):
                    self.render("confirmed-send")

    def write_report(self, folder, method):
        path = self.results / folder / "results/Case-report-full.json"
        path.parent.mkdir(parents=True)
        path.write_text(json.dumps({
            "HostEnvironmentInfo": {"ProcessorName": "Test CPU"},
            "Benchmarks": [{
                "FullName": method, "Type": "Type", "Method": method, "Parameters": "A=1&B=<x>",
                "Statistics": {"Mean": 1500, "ConfidenceInterval": {"Margin": 2}},
                "Memory": {"BytesAllocatedPerOperation": 128},
            }],
        }), encoding="utf-8")

    def test_performance_publishes_only_the_candidate(self):
        self.write_report("performance-results/baseline", "Old")
        self.write_report("performance-results/candidate", "New")
        page = self.render("performance")
        self.assertIn(r"| Type.New (A=1, B=\<x\>) | 1.50 µs | ± 2.00 ns | 128 |", page)
        self.assertNotIn("Old", page)

    def test_nats_excludes_profiled_allocation_runs(self):
        self.write_report("nats-results", "Send")
        self.write_report("nats-allocations", "Profiled")
        page = self.render("nats")
        self.assertIn("Type.Send", page)
        self.assertNotIn("Profiled", page)

    def test_missing_reports_are_rejected(self):
        with self.assertRaises(ValueError):
            self.render("performance")

    def test_every_kind_has_a_partial_a_page_and_a_workflow(self):
        workflows = "\n".join(
            path.read_text(encoding="utf-8") for path in (ROOT / ".github/workflows").glob("*.yml"))
        page = (ROOT / "website/docs/benchmarks.md").read_text(encoding="utf-8")
        for kind in docs.KINDS:
            with self.subTest(kind=kind):
                self.assertTrue((ROOT / f"website/docs/benchmarks/_{kind}.md").is_file())
                self.assertIn(f"kind: {kind}\n", workflows)
                self.assertIn(f"./benchmarks/_{kind}.md", page)


if __name__ == "__main__":
    unittest.main()
