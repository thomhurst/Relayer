from contextlib import redirect_stdout
import io
import json
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch
import xml.etree.ElementTree as ET

import impact_plan


ROOT = Path(__file__).resolve().parents[2]


def entry(project, **changes):
    return dict({
        "version": 1, "project": project, "confidence": "high", "reason": "input",
        "isTest": project.endswith(".Tests.csproj"), "buildOnly": False, "targetFrameworks": ["*"],
    }, **changes)


class ImpactPlanTests(unittest.TestCase):
    def render(self, selected):
        with tempfile.TemporaryDirectory() as folder:
            target = Path(folder) / "plan.slnf"
            output = io.StringIO()
            impact_plan.write_plan(selected, output, target)
            flags = dict(line.split("=", 1) for line in output.getvalue().splitlines())
            projects = json.loads(target.read_text())["solution"]["projects"] if target.exists() else None
            return flags, projects

    def test_all_tunit_hosts_in_solution_have_impact_and_match_test_convention(self):
        solution = {p.attrib["Path"] for p in ET.parse(ROOT / "Relayer.slnx").iter("Project")}
        for project in (ROOT / "tests").glob("*/*.csproj"):
            packages = {p.get("Include") for p in ET.parse(project).iter("PackageReference")}
            self.assertEqual("TUnit" in packages, "TUnit.Impact" in packages, project)
            self.assertEqual("TUnit" in packages, project.name.endswith(".Tests.csproj"), project)
            if "TUnit" in packages:
                self.assertIn(project.relative_to(ROOT).as_posix(), solution)

    def test_empty_and_build_only_plans_skip_all_execution(self):
        project = "Example.Tests.csproj"
        for plan in ([], [entry(project, buildOnly=True)]):
            flags, projects = self.render(impact_plan.selected_projects(plan, {project}, "net11.0"))
            self.assertEqual([], projects)
            self.assertNotIn("true", flags.values())

    def test_full_run_keeps_every_check_and_image(self):
        flags, projects = self.render(None)
        self.assertIsNone(projects)
        self.assertEqual("Relayer.slnx", flags.pop("solution"))
        self.assertEqual({"true"}, set(flags.values()))

    def test_non_solution_benchmark_never_enters_filter(self):
        unit = "tests/Relayer.Sagas.Tests/Relayer.Sagas.Tests.csproj"
        smoke = "tests/Relayer.AotSmoke/Relayer.AotSmoke.csproj"
        plan = [entry(unit), entry(smoke), entry("benchmarks/Extra.csproj")]
        flags, projects = self.render(impact_plan.selected_projects(plan, {unit, smoke}, "net11.0"))
        self.assertEqual([unit], projects)
        self.assertEqual({"tests", "aot"}, {k for k, v in flags.items() if v == "true"})

    def test_framework_specific_package_changes_only_start_the_affected_leg(self):
        tests = "tests/Relayer.Kafka.Tests/Relayer.Kafka.Tests.csproj"
        smoke = "tests/Relayer.AotSmoke/Relayer.AotSmoke.csproj"
        rows = [entry(tests, targetFrameworks=["net10.0"]), entry(smoke)]
        for framework, jobs in [("net10.0", {"tests", "docker", "kafka", "aot"}), ("net11.0", {"aot"})]:
            flags, _ = self.render(impact_plan.selected_projects(rows, {tests, smoke}, framework))
            self.assertEqual({key for key, value in flags.items() if value == "true"}, jobs)
        for bad in ([], "net10.0", ["net12.0"]):
            with self.assertRaises(ValueError):
                impact_plan.selected_projects([entry(tests, targetFrameworks=bad)], {tests}, "net10.0")

    def test_projects_enable_only_the_services_they_need(self):
        for project, expected in (
            ("Relayer.Outbox.PostgreSql.Tests", {"tests", "docker", "postgres", "kafka"}),
            ("Relayer.GooglePubSub.AotSmoke", {"pubsub", "docker", "emulator"}),
            ("Relayer.Aspire.Tests", {"tests", "docker", "aspire"}),
            ("Future.Tests", {"tests", "docker"}),
        ):
            flags, _ = self.render({f"tests/{project}/{project}.csproj"})
            self.assertEqual(expected, {k for k, v in flags.items() if v == "true"})

    @patch("impact_plan.subprocess.run")
    def test_bad_output_and_fallback_never_turn_into_empty_success(self, run):
        for output in ("oops", "{}", json.dumps([entry("Unknown.Tests.csproj")]),
                       json.dumps([entry("Relayer.csproj", confidence="fallback")])):
            run.return_value.stdout = output
            # GitHub turns a printed ::warning:: into an annotation, so a test must not let one through.
            printed = io.StringIO()
            with self.subTest(output=output), redirect_stdout(printed), \
                    patch.object(impact_plan, "SOLUTION", ROOT / "Relayer.slnx"):
                self.assertIsNone(impact_plan.plan_for_pull_request("HEAD", "net11.0"))
                self.assertRegex(printed.getvalue(), r"\A::warning::Running the full suite because .+\n\Z")
