import pytest

from faust.cli.worker import worker


@pytest.mark.parametrize("setting", [True, False])
@pytest.mark.parametrize(
    "argv,expected",
    [
        ([], None),
        (["--with-web"], True),
        (["--without-web"], False),
    ],
)
def test_web_enabled(argv, expected, setting, *, app, context):
    app.conf.web_enabled = setting
    options = worker._click.make_context("worker", list(argv)).params
    worker(context)._init_worker_options(**options)
    assert app.conf.web_enabled is (setting if expected is None else expected)
