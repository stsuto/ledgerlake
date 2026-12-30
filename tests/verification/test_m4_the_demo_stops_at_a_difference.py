"""Milestone 4: after each scenario the demo "compares the state of Postgres and the lake with the
expected result ... At the first difference it stops and exits non-zero, so it cannot tell a success
that did not happen" (SPEC.md, "Failure scenarios the demo must show").

The builder's test, `test_the_demo_stops_when_something_is_not_as_expected`, stops the demo with a
command that exits with another code than expected. No comparison of the demo fails in it. With
`expect` changed to print "ok" whatever it is given, both tests of `tests/integration/test_demo.py`
still passed. This test is for the comparison itself.
"""

from __future__ import annotations

import pytest

from lake import demo


def test_a_fact_that_holds_is_printed_as_ok(capsys: pytest.CaptureFixture[str]) -> None:
    demo.expect(True, "no silver table has moved")
    assert "ok: no silver table has moved" in capsys.readouterr().out


def test_a_fact_that_does_not_hold_stops_the_demo_and_is_not_printed_as_ok(
    capsys: pytest.CaptureFixture[str],
) -> None:
    with pytest.raises(demo.DemoStopped, match="no silver table has moved"):
        demo.expect(False, "no silver table has moved")
    assert "ok:" not in capsys.readouterr().out
