"""The AlertStream base class.

tom_alertstreams listens to streams and dispatches alerts to handlers.

``AlertStream`` is the abstract base class each stream implements (``listen()``).
The base class supplies ``dispatch_alert()``, which passes one alert to the handlers of
its topic.
"""
from __future__ import annotations

import abc
import logging
import threading
from typing import Any, ClassVar

from pydantic import BaseModel

from django.db import close_old_connections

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
    the database. Starting a stream is not a job of this class: the code that calls listen()
    does that.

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

    5. Optionally, get_available_topics(), for a broker that can list its topics. The Django
       admin offers the list as suggestions for the topic of a topic-handler mapping.

    6. Optionally, get_kafka_consumer_configuration(), for a stream that reads from a Kafka
       broker. ``readstreams set-offset`` needs it to change the offsets that the broker
       stores for the stream's consumer group.

    What you call from listen():

    * self.config — the validated options, an instance of configuration_class.
    * self.get_subscription_topics() — the names of the topics to subscribe to.
    * self.stop_requested — True when the stream has been asked to stop. Receive with a
      timeout of about one second and check it after each receive. When it is True, close
      the client and return.
    * self.wait_for_stop(timeout_seconds) — waits, and returns early when the stream is asked
      to stop. Call it in place of time.sleep().
    * self.dispatch_alert(topic, raw_alert) — passes one alert to the handlers of its topic.
      Pass anything else the broker delivers with an alert as a keyword argument (e.g.
      metadata=metadata).

    What the code that runs a stream calls (the readstreams command):

    * The constructor, with the topic handlers and the options.
    * listen(), once, in a thread of its own. When listen() raises, or returns although no
      stop was requested, the stream has ended: readstreams reports the error and does not
      call listen() again. A person starts the stream again.
    * request_stop(), from another thread, to make listen() return. An instance that was
      stopped is not started again; a new instance is created.
    """
    # in your subclass, specify a pydantic.BaseModel subclass to validate your
    # settings.ALERT_STREAMS OPTIONS dictionary.
    configuration_class: ClassVar[type[BaseModel]]

    # in your subclass, specify a unique (across configured streams) name for your stream
    STREAM_NAME: ClassVar[str]

    # in your subclass, optionally specify the topics that are mapped to the log_alert handler
    # when the stream's AlertStreamState record is created
    DEFAULT_TOPICS: ClassVar[tuple[str, ...]] = ()

    # get_available_topics() waits this long, at most, for the answer of the broker
    TOPIC_LIST_TIMEOUT_SECONDS: ClassVar[float] = 10.0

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

        listen() is called once. When it raises, readstreams logs the exception, reports the
        stream as ``error``, and does not call listen() again: the stream has ended until a
        person starts it again. So an implementation should:

          - Raise for a failure that a person has to deal with (the credentials were refused,
            a topic does not exist).
          - Not raise for a failure that ends by itself (the network was interrupted). A
            client library that is built on librdkafka (confluent-kafka, gcn-kafka,
            hop-client) connects to the broker again by itself. Where your client library
            does not, catch its exception and connect again inside listen(), after a wait
            with self.wait_for_stop().

        A handler that raises does not end listen(): dispatch_alert() catches and logs that
        exception.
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

    def get_available_topics(self) -> list[str]:
        """Ask the broker for the names of its topics.

        Override this in a stream class whose broker can list its topics. Wait for the answer
        no longer than ``TOPIC_LIST_TIMEOUT_SECONDS``.

        Returns:
            The topic names.

        Raises:
            NotImplementedError: In this base class. The Django admin then has no suggestions
                for the topic of a mapping of this stream.
        """
        raise NotImplementedError(f'{type(self).__qualname__} does not list the topics of its broker.')

    def get_kafka_consumer_configuration(self) -> dict[str, Any]:
        """Return the confluent-kafka configuration properties with which this stream's consumer connects.

        Override this in a stream class that reads from a Kafka broker. ``readstreams set-offset``
        connects with these properties, and changes the offsets of the consumer group that
        ``group.id`` names.

        Returns:
            The properties by name: ``bootstrap.servers``, ``group.id`` and those for
            authentication. Leave ``group.id`` out when the stream's options give no group ID.

        Raises:
            NotImplementedError: In this base class. ``readstreams set-offset`` then changes no
                offsets for this stream.
        """
        raise NotImplementedError(f'{type(self).__qualname__} does not supply a Kafka configuration.')

    # ----- what this base class supplies to listen() -----

    @property
    def stop_requested(self) -> bool:
        """True after request_stop() has been called. listen() then closes its client and returns."""
        return self._stop_event.is_set()

    def wait_for_stop(self, timeout_seconds: float) -> bool:
        """Wait until a stop is requested, for at most the given time.

        Args:
            timeout_seconds: The longest time to wait.

        Returns:
            True when a stop has been requested, False when the time passed first.
        """
        return self._stop_event.wait(timeout_seconds)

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

    # ----- what readstreams calls to stop this stream -----

    def request_stop(self) -> None:
        """Ask this stream to stop listening. This can be called from any thread.

        The call returns at once. listen() sees the request the next time it checks
        ``stop_requested``, closes its client and returns.
        """
        self._stop_event.set()
