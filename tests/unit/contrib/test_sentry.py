"""Tests for faust.contrib.sentry.

Most tests use a stub of the parts of ``sentry_sdk`` that we depend on, so that
they also run where the SDK is not installed.  ``test_real_sdk__*`` check the
number of reported events against the installed SDK.
"""

import asyncio
import json
import logging
import subprocess
import sys
import warnings
from pathlib import Path
from types import SimpleNamespace

import pytest

from faust.contrib import sentry
from faust.exceptions import ImproperlyConfigured

ROOT = Path(__file__).resolve().parents[3]
DSN = "http://public@127.0.0.1:9/1"


class StubSDK:
    """Stands in for sentry_sdk 2.x, including its automatic log capturing."""

    def __init__(self):
        self.init_calls = []
        self.events = []
        self.integrations = {}

    def init(
        self, dsn=None, *, integrations=(), environment=None, release=None, debug=False
    ):
        self.init_calls.append(
            {"dsn": dsn, "environment": environment, "release": release}
        )
        # LoggingIntegration is enabled by default;
        # the last integration of each type wins.
        self.integrations = {
            type(i): i for i in [StubLoggingIntegration(), *integrations]
        }

    def capture(self, record):
        self.events.append(record.getMessage())

    def call_handlers(self, original):
        """Wrap Logger.callHandlers, like LoggingIntegration does."""

        def callHandlers(logger, record):
            original(logger, record)
            integration = self.integrations.get(StubLoggingIntegration)
            if integration is not None and integration.event_level is not None:
                if record.levelno >= integration.event_level:
                    self.capture(record)

        return callHandlers


class StubLoggingIntegration:
    def __init__(self, level=logging.INFO, event_level=logging.ERROR):
        self.level = level
        self.event_level = event_level


class StubAioHttpIntegration: ...


@pytest.fixture()
def sdk(monkeypatch):
    stub = StubSDK()

    class EventHandler(logging.Handler):
        def emit(self, record):
            stub.capture(record)

    monkeypatch.setattr(sentry, "sentry_sdk", stub)
    monkeypatch.setattr(
        sentry,
        "_sdk_aiohttp",
        SimpleNamespace(AioHttpIntegration=StubAioHttpIntegration),
    )
    monkeypatch.setattr(
        sentry,
        "_sdk_logging",
        SimpleNamespace(
            EventHandler=EventHandler, LoggingIntegration=StubLoggingIntegration
        ),
    )
    monkeypatch.setattr(
        logging.Logger, "callHandlers", stub.call_handlers(logging.Logger.callHandlers)
    )
    return stub


@pytest.fixture()
def logger():
    logger = logging.Logger("test_sentry", level=logging.DEBUG)
    yield logger
    logger.handlers.clear()


def cancelled(**attrs):
    exc = asyncio.CancelledError()
    for name, value in attrs.items():
        setattr(exc, name, value)
    return exc


def test_setup__passes_options_to_sdk(app, sdk):
    sentry.setup(app, dsn=DSN, environment="staging", release="1.2.3")

    assert sdk.init_calls == [
        {"dsn": DSN, "environment": "staging", "release": "1.2.3"}
    ]
    assert StubAioHttpIntegration in sdk.integrations
    assert len(app.conf.loghandlers) == 1


def test_handler_from_dsn__initializes_sdk(sdk, logger):
    logger.addHandler(sentry.handler_from_dsn(DSN, environment="staging"))
    logger.error("failed")

    assert sdk.init_calls == [{"dsn": DSN, "environment": "staging", "release": None}]
    assert sdk.events == ["failed"]


def test_unknown_option_raises(app, sdk):
    with pytest.raises(TypeError, match="tags"):
        sentry.setup(app, dsn=DSN, tags={"a": "b"})
    assert not app.conf.loghandlers


def test_error_is_reported_once(app, sdk, logger):
    sentry.setup(app, dsn=DSN)
    logger.addHandler(app.conf.loghandlers[0])

    logger.error("failed")

    assert sdk.events == ["failed"]


def test_sdk_does_not_capture_logs_itself(app, sdk):
    # On sentry_sdk 3.x a `level` turns on sending all logs as Sentry logs.
    sentry.setup(app, dsn=DSN)

    integration = sdk.integrations[StubLoggingIntegration]
    assert integration.level is None
    assert integration.event_level is None


@pytest.mark.parametrize(
    "exc,reported",
    [
        (cancelled(), False),
        (cancelled(is_expected=True), False),
        (cancelled(is_expected=False), True),
        (KeyError("foo"), True),
    ],
)
def test_expected_cancel_is_not_reported(app, sdk, logger, exc, reported):
    sentry.setup(app, dsn=DSN)
    logger.addHandler(app.conf.loghandlers[0])

    logger.error("failed", exc_info=exc)

    assert sdk.events == (["failed"] if reported else [])


@pytest.mark.parametrize(
    "loglevel,expected",
    [
        (None, ["warning", "error"]),
        (logging.ERROR, ["error"]),
        (logging.INFO, ["info", "warning", "error"]),
    ],
)
def test_loglevel(app, sdk, logger, loglevel, expected):
    sentry.setup(app, dsn=DSN, loglevel=loglevel)
    logger.addHandler(app.conf.loghandlers[0])

    logger.info("info")
    logger.warning("warning")
    logger.error("error")

    assert sdk.events == expected


def test_user_integrations_override_ours(app, sdk):
    mine = StubLoggingIntegration(level=logging.INFO, event_level=None)

    sentry.setup(app, dsn=DSN, integrations=[mine])

    assert sdk.integrations[StubLoggingIntegration] is mine
    assert StubAioHttpIntegration in sdk.integrations


@pytest.mark.parametrize("dsn", [None, ""])
def test_no_dsn(app, sdk, dsn):
    assert sentry.handler_from_dsn(dsn) is None
    sentry.setup(app, dsn=dsn)

    assert not sdk.init_calls
    assert not app.conf.loghandlers


@pytest.mark.parametrize("name", ["workers", "max_queue_size", "include_paths"])
def test_setup__raven_argument_is_deprecated(app, sdk, name):
    # None, as passing any value at all should warn.
    with pytest.warns(DeprecationWarning, match=name) as record:
        sentry.setup(app, dsn=DSN, **{name: None})

    assert [w.filename for w in record] == [__file__]
    assert len(sdk.init_calls) == 1
    assert len(app.conf.loghandlers) == 1


@pytest.mark.parametrize("name", ["workers", "qsize", "include_paths"])
def test_handler_from_dsn__raven_argument_is_deprecated(sdk, name):
    with pytest.warns(DeprecationWarning, match=name) as record:
        assert sentry.handler_from_dsn(DSN, **{name: None}) is not None

    assert [w.filename for w in record] == [__file__]
    assert len(sdk.init_calls) == 1


def test_no_warnings_by_default(app, sdk):
    with warnings.catch_warnings():
        warnings.simplefilter("error")
        sentry.setup(app, dsn=DSN, environment="staging")
        sentry.handler_from_dsn(DSN)


def test_sdk_not_installed(app, monkeypatch):
    monkeypatch.setattr(sentry, "sentry_sdk", None)

    with pytest.raises(ImproperlyConfigured, match="sentry_sdk"):
        sentry.handler_from_dsn(DSN)
    with pytest.raises(ImproperlyConfigured, match="sentry_sdk"):
        sentry.setup(app, dsn=DSN)


REAL_SDK_SCRIPT = """
import asyncio, json, logging, sys
import faust
from faust.contrib import sentry

events = []

def before_send(event, hint):
    events.append(event)
    return None  # drop the event, so that nothing is sent

app = faust.App("test-sentry")
sentry.setup(
    app,
    dsn=sys.argv[1],
    environment="staging",
    before_send=before_send,
    send_client_reports=False,
    auto_enabling_integrations=False,
)
[handler] = app.conf.loghandlers
logging.root.addHandler(handler)
logger = logging.getLogger("test_sentry")

def report(exc=None):
    events.clear()
    logger.error("failed", exc_info=exc)
    return [event.get("environment") for event in events]

unexpected = asyncio.CancelledError()
unexpected.is_expected = False
print(json.dumps({
    "error": report(),
    "exception": report(KeyError("foo")),
    "expected_cancel": report(asyncio.CancelledError()),
    "unexpected_cancel": report(unexpected),
}))
"""


@pytest.fixture(scope="module")
def real_sdk_events():
    """The environment of each event reported by the installed SDK.

    Runs in a subprocess, as the SDK patches the standard library and aiohttp
    for the rest of the process.
    """
    pytest.importorskip("sentry_sdk")
    process = subprocess.run(
        [sys.executable, "-c", REAL_SDK_SCRIPT, DSN],
        cwd=ROOT,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True,
        timeout=60,
    )
    assert process.returncode == 0, process.stderr
    return json.loads(process.stdout.splitlines()[-1])


@pytest.mark.parametrize("case", ["error", "exception", "unexpected_cancel"])
def test_real_sdk__error_is_reported_once(real_sdk_events, case):
    assert real_sdk_events[case] == ["staging"]


def test_real_sdk__expected_cancel_is_not_reported(real_sdk_events):
    assert real_sdk_events["expected_cancel"] == []
