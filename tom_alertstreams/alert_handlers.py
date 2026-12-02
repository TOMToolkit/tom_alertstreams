"""This module is an example of where an INSTALLED_APP puts its alert handlers.

``TomAlertstreamsConfig.ready()`` autodiscovers the ``alert_handlers.py`` modules
in all the INSTALLED_APPS. Decorated (i.e. ``@alerthandler``) functions are
validated and registered as alert handlers. Registered alert handlers are available
in the admin interface to be associated with alertstream topics.

``tom_alertstreams/alert_handler_registry.py`` describes the signature of a handler and
defines the registry dictionary itself.
"""
from __future__ import annotations

import logging
from typing import Any

from tom_alertstreams.alert_handler_registry import alerthandler
from tom_alertstreams.alertstreams.alertstream import AlertStream

logger = logging.getLogger(__name__)

# log_alert() writes at most this many characters of an alert's repr() to the log.
MAXIMUM_LOGGED_ALERT_CHARACTERS = 500


@alerthandler
def log_alert(raw_alert: Any, alert_stream: AlertStream, topic: str, **kwargs: Any) -> None:
    """The demonstration AlertHandler: Write one INFO log line for the given alert.

    Args:
        raw_alert: The alert as the stream's client library delivered it.
        alert_stream: The AlertStream instance that received the alert.
        topic: The topic the alert arrived on.
        **kwargs: Any other keyword arguments that the stream class passes. Their names are
            logged, which shows the author of a new handler what that stream class supplies.
    """
    if not logger.isEnabledFor(logging.INFO):
        return  # if we're not even logging, exit early

    alert_text = repr(raw_alert)
    # trim the alert so the log isn't unwieldy
    if len(alert_text) > MAXIMUM_LOGGED_ALERT_CHARACTERS:
        alert_text = (f'{alert_text[:MAXIMUM_LOGGED_ALERT_CHARACTERS]}... '
                      f'({len(alert_text)} characters in all)')

    logger.info(
        f'{type(alert_stream).__name__} received an alert on topic "{topic}": '
        f'type={type(raw_alert).__name__}, other keyword arguments={sorted(kwargs)}, alert={alert_text}'
    )
