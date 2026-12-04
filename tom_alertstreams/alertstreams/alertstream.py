"""The AlertStream base class and the functions that read ALERT_STREAMS.

tom_alertstreams listens to streams and dispatches alerts to handlers.

* ``AlertStream`` — the abstract base class each stream implements (``listen()``).
  The base class supplies ``dispatch_alert()``, which passes one alert to the handlers of
  its topic.
* ``get_alert_streams()`` / ``get_default_alert_streams()`` / ``get_alert_stream_classes()``
  — functions that turn the ``ALERT_STREAMS`` setting into stream instances (or classes)
  for the ``readstreams`` management command and any other consumer.
"""
from __future__ import annotations

import abc
import logging
import threading
import time
from typing import Any, ClassVar

from pydantic import BaseModel, ValidationError

from django.conf import settings
from django.core.exceptions import ImproperlyConfigured
from django.db import close_old_connections
from django.utils.module_loading import import_string

from tom_alertstreams.alert_handler_registry import AlertHandler, get_alert_handler_path

logger = logging.getLogger(__name__)


# ---------------------------------------------------------------------------
# AlertStream abstract base class
# ---------------------------------------------------------------------------

class AlertStream(abc.ABC):
    """Abstract base class for alert stream implementations.

    An AlertStream instance is one connection to one broker. It has two jobs. It receives
    alerts from the broker: a subclass writes that, in listen(). It passes each alert to the
    handlers of the alert's topic: this class does that, in dispatch_alert(). Its options and
    its topic handlers are given to it when it is created; it reads neither the settings nor
    the database. Starting a stream, and starting it again after a failure, is not a job of
    this class: the code that calls listen() does that.

    What you write in a subclass:

    1. A configuration class: a subclass of pydantic.BaseModel whose fields are the keys of
       the stream's OPTIONS in ALERT_STREAMS (connection, credentials, group ID). Pydantic
       validates the options when the stream is created, and its error message names each
       field that is missing or has the wrong type. For example::

           class MyStreamConfig(BaseModel):
               URL: str
               USERNAME: str
               PASSWORD: str
               START_POSITION: str = 'LATEST'

       The topics of a stream and their handlers are not options. They are the
       topic_handlers argument of the constructor.

    2. Two class variables:
         configuration_class = MyStreamConfig
         STREAM_NAME = 'mystream'           # short canonical name, unique per stream

    3. listen() -> None. It connects to the broker once and receives alerts until a stop is
       requested. For example::

           def listen(self) -> None:
               broker_consumer = BrokerConsumer(self.config.URL, self.config.USERNAME, self.config.PASSWORD)
               broker_consumer.subscribe(self.get_subscription_topics())
               try:
                   while not self.stop_requested:
                       message = broker_consumer.poll(timeout=1.0)
                       if message is not None:
                           self.dispatch_alert(message.topic(), message.value())
               finally:
                   broker_consumer.close()

    4. Optionally, an override of get_subscription_topics() and get_handlers_for_topic(), for
       a broker whose topics can be given as patterns that match several topics. The defaults
       in this class use each key of topic_handlers as the exact name of one topic.

    What you call from listen():

    * self.config — the validated options, an instance of configuration_class.
    * self.get_subscription_topics() — the names of the topics to subscribe to.
    * self.stop_requested — True when the stream has been asked to stop. Receive with a
      timeout of about one second and check it after each receive. When it is True, close
      the client and return.
    * self.dispatch_alert(topic, raw_alert) — passes one alert to the handlers of its topic.
      Pass anything else the broker delivers with an alert as a keyword argument (e.g.
      metadata=metadata).

    What the code that runs a stream calls (the readstreams command):

    * The constructor, with the topic handlers and the options.
    * listen(), in a thread of its own. When listen() raises, or returns although no stop
      was requested, it is called again after a delay. listen() therefore does not reconnect
      after a failure.
    * request_stop(), from another thread, to make listen() return. An instance that was
      stopped is not started again; a new instance is created.
    """
    # in your subclass, specify a pydantic.BaseModel subclass to validate your
    # settings.ALERT_STREAMS OPTIONS dictionary.
    configuration_class: ClassVar[type[BaseModel]]

    # in your subclass, specify a unique (across configured streams) name for your stream
    STREAM_NAME: ClassVar[str]

    # wait this long to restart your listen() method if it returns or raises
    RESTART_DELAY_SECONDS: ClassVar[float] = 30.0

    # in your subclass, optionally specify the topics that are mapped to the log_alert handler
    # when the stream's AlertStreamState record is created
    DEFAULT_TOPICS: ClassVar[tuple[str, ...]] = ()

    def __init__(self, *, topic_handlers: dict[str, list[AlertHandler]], **kwargs: Any) -> None:
        """Validate the options and keep the topic handlers. No network request is made here.

        Args:
            topic_handlers: For each topic to subscribe to, the handler functions to call, in
                this order, for each alert that arrives on the topic. Each handler must be a
                function, as every handler registered with ``@alerthandler`` is: a log message
                names a handler by its dotted path (``module.function``).
            **kwargs: The ``OPTIONS`` of the stream's ``ALERT_STREAMS`` entry, passed as keyword
                arguments. ``configuration_class`` validates them, and the result is kept as
                ``self.config``.

        Raises:
            pydantic.ValidationError: If the options do not fit ``configuration_class``.
        """
        # read and validate the alertstream configuration
        self.config: BaseModel = self.configuration_class(**kwargs)

        # mapping from a topic to a list of alert handlers
        self.alert_handlers: dict[str, list[AlertHandler]] = {
            topic: list(handlers) for topic, handlers in topic_handlers.items()
        }

        # Set by request_stop(). listen() reads it with stop_requested.
        self._stop_event = threading.Event()

    # ----- what a subclass implements -----

    @abc.abstractmethod
    def listen(self) -> None:
        """Connect to the broker once and receive alerts until a stop is requested.

        An implementation should:
          1. Connect to the broker using the options in self.config.
          2. Subscribe to the topics that self.get_subscription_topics() returns.
          3. Receive with a timeout of about one second, and check self.stop_requested after
             each receive. When it is True, close the client and return. A client that is
             closed leaves its consumer group at once; a client that is not closed stays a
             member of the group until the broker's session timeout.
          4. Pass each alert to its handlers with:

               self.dispatch_alert(topic, raw_alert)

             Pass anything else the broker delivers with an alert as a keyword argument:

               self.dispatch_alert(topic, raw_alert, metadata=metadata)  # Hopskotch example

        This method is allowed to raise (the broker closed the connection, the credentials
        were refused, an alert could not be decoded). The code that called listen() logs the
        exception and calls listen() again after a delay, so an implementation should NOT
        contain its own loop that reconnects. A handler that raises does not end listen():
        dispatch_alert() catches and logs that exception.
        """
        pass  # implement me in your subclass

    # ----- what a subclass may override -----

    def get_handlers_for_topic(self, topic: str) -> list[AlertHandler]:
        """Return the handlers for an alert that arrived on the given topic.

        This base class looks up the topic by its exact name. Override this in a stream class
        whose ``topic_handlers`` keys can be patterns that match several topics.

        Args:
            topic: The name of the topic an alert arrived on.

        Returns:
            The handlers, in the order they are called. Empty list when the topic has none.
        """
        return self.alert_handlers.get(topic, [])

    def get_subscription_topics(self) -> list[str]:
        """Return the names of the topics to subscribe to.

        This base class returns the keys of ``topic_handlers``. Override this in a stream
        class whose keys can be patterns: return the names of the topics the patterns match.

        Returns:
            The topic names.
        """
        return list(self.alert_handlers)

    # ----- what this base class supplies to listen() -----

    @property
    def stop_requested(self) -> bool:
        """True after request_stop() has been called. listen() then closes its client and returns."""
        return self._stop_event.is_set()

    def dispatch_alert(self, topic: str, raw_alert: Any, **kwargs: Any) -> None:
        """Pass one alert to each handler of its topic. listen() calls this for every alert.

        Each handler is called as
        ``handler(raw_alert, alert_stream=self, topic=topic, **kwargs)``.

        NB: The two calls to ``django.db.close_old_connections()`` mimic the way Django brackets
        an HTTP request.
         - When ``CONN_MAX_AGE`` is set to the Django default of 0, a stream holds no open
           database connection while it waits for the next alert.
         - With a ``CONN_MAX_AGE`` > 0, the connection is kept open during the wait for the next
           alert and the call to ``django.db.close_old_connections()`` before the handlers
           (at the beginning of the method) closes the connection if it has become older than
           ``CONN_MAX_AGE``.

        Args:
            topic: The name of the topic the alert arrived on.
            raw_alert: The alert as the stream's client library delivered it.
            **kwargs: Anything else that listen() received with the alert and passes on to the
                handlers, as keyword arguments (Hopskotch passes ``metadata``).
        """
        close_old_connections()  # django.db.close_old_connections()

        subclass_name = type(self).__qualname__
        handlers = self.get_handlers_for_topic(topic)

        if not handlers:
            # not expected because a stream subscribes only to topics that have handlers
            logger.warning(
                f'{subclass_name}: an alert arrived on topic "{topic}", which has no handler. '
                f'The alert is not handled.'
            )

        # Call each handler. An exception from one handler is logged, and the next is called.
        for handler in handlers:
            try:
                handler(raw_alert, alert_stream=self, topic=topic, **kwargs)
            except Exception as error:
                logger.exception(
                    f'{subclass_name}: handler {get_alert_handler_path(handler)} raised '
                    f'{type(error).__name__} for an alert on topic "{topic}": {error}'
                )

        close_old_connections()  # django.db.close_old_connections()

    # ----- methods that readstreams calls to run and stop this stream -----

    def request_stop(self) -> None:
        """Ask this stream to stop listening. This can be called from any thread.

        The call returns at once. listen() sees the request the next time it checks
        ``stop_requested``, closes its client and returns.
        """
        self._stop_event.set()

    def run(self) -> None:
        """Wrapper for listen(), restarting it forever so a stream can't die silently.

        This wrapper logs any failure and restarts listen() after RESTART_DELAY_SECONDS.

        readstreams calls run(), not listen() directly, in one thread per stream.
        Because each listen() runs in a bare Thread with no restart, an exception that
        escapes listen() would otherwise kill that one stream permanently — and
        silently — while the other streams keep running.
        """
        while True:
            try:
                self.listen()  # not intended to return
                # if listen() does return, somehow the session ended (e.g. the consumer was closed).
                # So, log warning and restart it.
                logger.warning(
                    f'{self.STREAM_NAME}: listen() returned; restarting in {self.RESTART_DELAY_SECONDS}s.'
                )
            except Exception as exc:
                logger.exception(
                    f'{self.STREAM_NAME}: listen() failed ({exc.__class__.__name__}: {exc}); '
                    f'restarting in {self.RESTART_DELAY_SECONDS}s.'
                )
            time.sleep(self.RESTART_DELAY_SECONDS)


# ---------------------------------------------------------------------------
# Module-level helper functions
# ---------------------------------------------------------------------------

def get_alert_stream_classes() -> list[type[AlertStream]]:
    """Return the imported class for each configured alert stream.

    Imports each active stream class from settings.ALERT_STREAMS by its dotted
    NAME path. Does NOT instantiate the classes — this is the lightweight
    alternative to get_alert_streams() for when you only need access to class
    attributes (e.g. STREAM_NAME).

    Streams that are inactive (ACTIVE=False) are skipped. Streams that fail to
    import are logged and skipped so a single misconfigured entry doesn't break
    the caller.
    """
    classes: list[type[AlertStream]] = []
    for stream_config in getattr(settings, 'ALERT_STREAMS', []):
        if not stream_config.get('ACTIVE', True):
            continue
        try:
            classes.append(import_string(stream_config['NAME']))
        except (ImportError, AttributeError, KeyError) as exc:
            logger.warning(
                f'get_alert_stream_classes: could not import {stream_config.get("NAME")}: {exc}'
            )
    return classes


def get_default_alert_streams() -> list[AlertStream]:
    """Return the AlertStream instances configured in settings.ALERT_STREAMS.

    `get_alert_streams()` is the general function. Here, we call that function
    and pass in the configuration dictionary from settings.ALERT_STREAMS.

    Raises:
        ImproperlyConfigured: if ALERT_STREAMS is not defined in settings, or if
            any stream's configuration is invalid.
    """
    try:
        return get_alert_streams(settings.ALERT_STREAMS)
    except AttributeError as err:
        raise ImproperlyConfigured(
            f'ALERT_STREAMS is not configured in settings.py: {err}'
        ) from err


def get_alert_streams(alert_stream_configs: list) -> list[AlertStream]:
    """Instantiate and return AlertStream objects from a list of config dicts.

    Use this function if your alert streams are configured somewhere other
    than settings.ALERT_STREAMS.

    Each config dict must have:
        NAME (str): dotted-path to an AlertStream subclass
        OPTIONS (dict): keyword arguments passed to the subclass constructor
        ACTIVE (bool, optional): if False, skip this stream (defaults to True)

    Args:
        alert_stream_configs: List of configuration dictionaries from ALERT_STREAMS.

    Returns:
        A list of instantiated AlertStream subclass objects for active streams.

    Raises:
        ImproperlyConfigured: if a NAME cannot be imported, or if Pydantic
            validation of OPTIONS fails for any stream.
    """
    alert_streams = []
    for alert_stream_config in alert_stream_configs:
        if not alert_stream_config.get('ACTIVE', True):
            logger.debug(
                f'get_alert_streams: skipping inactive stream: {alert_stream_config["NAME"]}'
            )
            continue

        # Dynamically import the AlertStream subclass by dotted-path name.
        try:
            klass = import_string(alert_stream_config['NAME'])
        except ImportError as err:
            raise ImproperlyConfigured(
                f'Could not import AlertStream class "{alert_stream_config["NAME"]}". '
                f'Check the NAME key in your ALERT_STREAMS setting. Error: {err}'
            ) from err

        # Pydantic validates required fields in OPTIONS and raises ValidationError
        # with field-level detail if anything is missing or mistyped.
        try:
            alert_stream: AlertStream = klass(**alert_stream_config.get('OPTIONS', {}))
        except ValidationError as err:
            raise ImproperlyConfigured(
                f'Configuration for {alert_stream_config["NAME"]} is invalid:\n{err}'
            ) from err

        alert_streams.append(alert_stream)

    return alert_streams
