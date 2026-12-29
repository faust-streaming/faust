"""Report worker errors to Sentry, using :pypi:`sentry-sdk`.

Install with ``pip install faust-streaming[sentry]``, then::

    import faust
    from faust.contrib import sentry

    app = faust.App("myapp")
    sentry.setup(
        app,
        dsn="https://key@sentry.example.com/1",
        environment="production",
        release="1.0.0",
    )

Extra keyword arguments are passed on to ``sentry_sdk.init()``, which raises
:exc:`TypeError` for options it does not know.

Log records reach Sentry only through the handler added to
:setting:`loghandlers`: the capturing that ``sentry_sdk`` does by itself (its
``LoggingIntegration``) is turned off, as it would report every error a second
time.  On ``sentry_sdk`` 2.x this also turns off log breadcrumbs.  To configure
it differently, pass your own ``LoggingIntegration`` in the ``integrations``
argument.

Only a Faust worker installs the handlers in :setting:`loghandlers`.  If the app
runs without one (embedded in another program), call :func:`handler_from_dsn`
instead of :func:`setup`, and add the handler to a logger yourself.
"""

import asyncio
import logging
import warnings
from typing import Any, Iterable, Optional

from faust.exceptions import ImproperlyConfigured
from faust.types import AppT

try:
    import sentry_sdk
    import sentry_sdk.integrations.aiohttp as _sdk_aiohttp
    import sentry_sdk.integrations.logging as _sdk_logging
except ImportError:  # pragma: no cover
    # None means that the optional extra is not installed.  mypy cannot widen
    # a module to Optional; same pattern, and same ignore, as
    # ``sensors/prometheus.py``.
    sentry_sdk = None  # type: ignore[assignment]
    _sdk_aiohttp = None  # type: ignore[assignment]
    _sdk_logging = None  # type: ignore[assignment]


__all__ = ["handler_from_dsn", "setup"]

DEFAULT_LEVEL: int = logging.WARNING

#: Default of the deprecated arguments, to tell if one was passed.
_NOT_GIVEN: Any = object()


class _ExpectedCancelFilter(logging.Filter):
    """Drop records for expected :exc:`asyncio.CancelledError` exceptions.

    A cancellation is expected unless the exception has an ``is_expected``
    attribute set to :const:`False`.
    """

    def filter(self, record: logging.LogRecord) -> bool:
        return not self._is_expected_cancel(record)

    def _is_expected_cancel(self, record: logging.LogRecord) -> bool:
        if record.exc_info and record.exc_info[0] is not None:
            return bool(
                issubclass(record.exc_info[0], asyncio.CancelledError)
                and getattr(record.exc_info[1], "is_expected", True)
            )
        return False


def _warn_ignored(**arguments: Any) -> None:
    for name, value in arguments.items():
        if value is not _NOT_GIVEN:
            warnings.warn(
                f"The {name!r} argument is deprecated and ignored: "
                "it only applied to the `raven` library.",
                DeprecationWarning,
                stacklevel=3,
            )


def _init_sdk(
    dsn: Optional[str],
    loglevel: Optional[int],
    integrations: Optional[Iterable[Any]] = None,
    **options: Any,
) -> Optional[logging.Handler]:
    if sentry_sdk is None:
        raise ImproperlyConfigured(
            "faust.contrib.sentry requires the `sentry_sdk` library."
        )
    if not dsn:
        return None
    sentry_sdk.init(
        dsn=dsn,
        integrations=[
            _sdk_aiohttp.AioHttpIntegration(),
            # Both levels have to be None: `event_level` stops SDK 2.x from
            # reporting errors a second time (bypassing our filter), and
            # `level` stops SDK 3.x from sending all logs as Sentry logs.
            _sdk_logging.LoggingIntegration(level=None, event_level=None),
            # The SDK uses the last integration of each type,
            # so the user can override ours.
            *(integrations or ()),
        ],
        **options,
    )
    handler = _sdk_logging.EventHandler(
        level=loglevel if loglevel is not None else DEFAULT_LEVEL
    )
    handler.addFilter(_ExpectedCancelFilter())
    return handler


def handler_from_dsn(
    dsn: Optional[str] = None,
    workers: int = _NOT_GIVEN,
    include_paths: Optional[Iterable[str]] = _NOT_GIVEN,
    loglevel: Optional[int] = None,
    qsize: int = _NOT_GIVEN,
    **kwargs: Any,
) -> Optional[logging.Handler]:
    """Initialize ``sentry_sdk`` and return a log handler reporting to it.

    Returns :const:`None`, without initializing the SDK, if there is no `dsn`.

    The `workers`, `include_paths` and `qsize` arguments are deprecated
    and ignored.  Other keyword arguments are passed to ``sentry_sdk.init()``.

    Raises:
        ImproperlyConfigured: if ``sentry_sdk`` is not installed,
            even if there is no `dsn`.
    """
    _warn_ignored(workers=workers, include_paths=include_paths, qsize=qsize)
    return _init_sdk(dsn, loglevel, **kwargs)


def setup(
    app: AppT,
    *,
    dsn: Optional[str] = None,
    workers: int = _NOT_GIVEN,
    max_queue_size: int = _NOT_GIVEN,
    include_paths: Optional[Iterable[str]] = _NOT_GIVEN,
    loglevel: Optional[int] = None,
    **kwargs: Any,
) -> None:
    """Initialize ``sentry_sdk`` and report the log records of `app` to it.

    Does nothing if there is no `dsn`.

    The `workers`, `max_queue_size` and `include_paths` arguments are
    deprecated and ignored.  Other keyword arguments, such as ``environment``
    and ``release``, are passed to ``sentry_sdk.init()``.

    Raises:
        ImproperlyConfigured: if ``sentry_sdk`` is not installed,
            even if there is no `dsn`.
    """
    _warn_ignored(
        workers=workers,
        max_queue_size=max_queue_size,
        include_paths=include_paths,
    )
    handler = _init_sdk(dsn, loglevel, **kwargs)
    if handler is not None:
        app.conf.loghandlers.append(handler)
