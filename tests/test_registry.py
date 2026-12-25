"""The dashboard and the metric dictionary must agree."""

import re
from pathlib import Path

from brokerbench.api.exports.pdf_charts import COMPARED
from brokerbench.core.metrics import GROUPS, METRIC_BY_KEY, METRICS

PAGE = Path(__file__).parent.parent / "frontend/src/features/compare/ComparePage.tsx"


def test_dashboard_and_report_compare_the_same_existing_metrics():
    listed = re.search(r"const RESULTS = \[(.*?)\]", PAGE.read_text(), re.S)
    assert listed
    keys = re.findall(r'"(\w+)"', listed[1])
    assert tuple(keys) == COMPARED
    assert set(keys) <= set(METRIC_BY_KEY)


def test_every_metric_belongs_to_a_titled_group():
    assert {m.group for m in METRICS} == set(GROUPS)  # docs/METRICS.md lists metrics by group
