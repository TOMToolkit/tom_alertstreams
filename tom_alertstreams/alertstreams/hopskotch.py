"""The stream class for SCiMMA Hopskotch (https://hop.scimma.org).

The class needs the hop-client library, which is installed with the ``hopskotch`` extra::

    pip install "tom-alertstreams[hopskotch]"
"""
from __future__ import annotations

import logging
import re
import time
from typing import Any, ClassVar, Literal
from urllib.parse import urlsplit

from confluent_kafka import KafkaException
from hop import Stream
from hop.auth import Auth
from hop.io import Consumer, StartPosition, list_topics
from pydantic import BaseModel, Field

from tom_alertstreams.alert_handler_registry import AlertHandler
from tom_alertstreams.alertstreams.alertstream import AlertStream

logger = logging.getLogger(__name__)


class HopskotchConfig(BaseModel):
    """The OPTIONS of a HopskotchAlertStream entry in ALERT_STREAMS.

    Attributes:
        URL: The address of the broker, ``'kafka://kafka.scimma.org/'``.
        GROUP_ID: The Kafka consumer group ID. SCiMMA requires that it starts with the username
            and a hyphen.
        USERNAME: The username of a SCiMMA credential (see https://hop.scimma.org).
        PASSWORD: The password of that credential.
        START_POSITION: Where to start when the broker has no stored position for the group:
            ``'LATEST'`` for new alerts only, ``'EARLIEST'`` for all alerts the broker still has.
    """
    URL: str
    GROUP_ID: str
    # min_length=1 ensures that these two options have a non-trivial value: not an empty string.
    USERNAME: str = Field(min_length=1)
    PASSWORD: str = Field(min_length=1)
    START_POSITION: Literal['LATEST', 'EARLIEST'] = 'LATEST'


class HopskotchAlertStream(AlertStream):
    """Receives alerts from Hopskotch with the hop-client library (https://hop-client.readthedocs.io).

    A handler receives each alert as hop-client deserialized it (a ``hop.models`` object such as
    ``JSONBlob``), and the alert's ``hop.io.Metadata`` as the keyword argument ``metadata``.

    A topic of ``topic_handlers`` can be a pattern. There are three kinds of topic:

    1. A name with no ``*`` in it is the exact name of one topic.
    2. A name with a ``*`` in it is a regular expression. It is for each topic of the broker
       that it matches from the start of the topic's name (``re.match``): ``hermes.*``.
    3. ``*`` alone is for each topic of the broker that 1 and 2 leave without a handler.

    An ALERT_STREAMS entry::

        {
            'STREAM_CLASS_PATH': 'tom_alertstreams.alertstreams.hopskotch.HopskotchAlertStream',
            'OPTIONS': {
                'URL': 'kafka://kafka.scimma.org/',
                'GROUP_ID': os.environ.get('SCIMMA_AUTH_USERNAME', '') + '-my-tom',
                'USERNAME': os.environ.get('SCIMMA_AUTH_USERNAME', ''),
                'PASSWORD': os.environ.get('SCIMMA_AUTH_PASSWORD', ''),
            },
        }
    """
    configuration_class = HopskotchConfig
    STREAM_NAME = 'hopskotch'
    DEFAULT_TOPICS = ('sys.heartbeat',)
    config: HopskotchConfig  # specify type of this base class property in this subclass

    TOPIC_CHECK_INTERVAL_SECONDS: ClassVar[float] = 3600.0

    # The open hop consumer while listen() runs. request_stop() calls its stop().
    _hop_consumer: Consumer | None = None

    def get_available_topics(self) -> list[str]:
        """Ask the broker for the names of the topics that the credential can read."""
        hop_auth = Auth(self.config.USERNAME, self.config.PASSWORD)
        topics_on_broker = list_topics(self.config.URL, hop_auth, timeout=self.TOPIC_LIST_TIMEOUT_SECONDS)
        # Leave out Kafka's own topics, such as __consumer_offsets.
        return [topic for topic in topics_on_broker if not (topic.startswith('__') and '.' not in topic)]

    def get_kafka_consumer_configuration(self) -> dict[str, Any]:
        """Return the configuration properties with which hop-client connects this stream to the broker."""
        hop_auth = Auth(self.config.USERNAME, self.config.PASSWORD)
        return {
            'bootstrap.servers': urlsplit(self.config.URL).netloc,  # kafka.scimma.org in kafka://kafka.scimma.org/
            'group.id': self.config.GROUP_ID,
            **hop_auth(),  # an Auth object, when called, returns its properties for authentication
        }

    def get_handlers_for_topic(self, topic: str) -> list[AlertHandler]:
        """Return the handlers for an alert that arrived on the given topic.

        The exact name is looked up first, then each regular expression in the order of
        ``topic_handlers``, then ``*``. The handlers of the first one found are returned.
        """
        if topic in self.alert_handlers:
            return self.alert_handlers[topic]

        for topic_pattern, handlers in self.alert_handlers.items():
            if '*' in topic_pattern and topic_pattern != '*' and re.match(topic_pattern, topic):
                return handlers

        return self.alert_handlers.get('*', [])

    def get_subscription_topics(self) -> list[str]:
        """Return the exact names in ``topic_handlers``, and each topic of the broker that a pattern matches.

        The broker is asked for its topics only when ``topic_handlers`` has a pattern.
        """
        exact_names = [topic for topic in self.alert_handlers if '*' not in topic]
        if len(exact_names) == len(self.alert_handlers):
            return exact_names  # no pattern

        # A topic of the broker is subscribed to when get_handlers_for_topic() finds handlers for it.
        topics_with_handlers = [topic for topic in self.get_available_topics() if self.get_handlers_for_topic(topic)]
        # dict.fromkeys() removes the names that are in both lists and keeps the order.
        return list(dict.fromkeys(exact_names + topics_with_handlers))

    def request_stop(self) -> None:
        """Ask this stream to stop listening.

        The hop consumer's read() does not return while no alert arrives, so listen() cannot check
        stop_requested between alerts. This method therefore also calls stop() on the open
        consumer, which ends read().
        """
        super().request_stop()
        if self._hop_consumer is not None:
            self._hop_consumer.stop()

    def listen(self) -> None:
        """Connect to Hopskotch and receive alerts until a stop is requested.

        While listen() runs, the broker can get a new topic that matches a pattern. listen()
        checks for that every ``TOPIC_CHECK_INTERVAL_SECONDS``. When the topics to subscribe to
        have changed, it closes its consumer and opens one for the new topics.

        Raises:
            ValueError: If there is no topic to subscribe to.
        """
        subscribed_topics = self.get_subscription_topics()

        # Each pass of this loop is one connection to the broker, for one list of topics.
        while True:
            if not subscribed_topics:
                # hop-client raises a ValueError for this case too. This message says what to do.
                raise ValueError(
                    f'HopskotchAlertStream has no topic to subscribe to. The topics of its topic-handler '
                    f'mappings are {list(self.alert_handlers)}, and the broker has no topic that matches. '
                    f'Assign a topic to a handler for this stream in the Django admin.'
                )

            # hop-client takes the topics from the URL: kafka://kafka.scimma.org/topic1,topic2
            stream_url = f'{self.config.URL.rstrip("/")}/{",".join(subscribed_topics)}'
            hop_stream = Stream(
                auth=Auth(self.config.USERNAME, self.config.PASSWORD),
                start_at=StartPosition[self.config.START_POSITION],
            )
            next_topic_check_time = time.monotonic() + self.TOPIC_CHECK_INTERVAL_SECONDS
            changed_topics: list[str] | None = None  # the new list, when a check finds that the topics have changed

            self._hop_consumer = hop_stream.open(stream_url, 'r', group_id=self.config.GROUP_ID)
            try:
                # read() yields each alert with its metadata
                for alert, metadata in self._hop_consumer.read(metadata=True):
                    self.dispatch_alert(metadata.topic, alert, metadata=metadata)

                    # The check for new topics is made when an alert arrives and the interval is over.
                    if time.monotonic() >= next_topic_check_time:
                        next_topic_check_time = time.monotonic() + self.TOPIC_CHECK_INTERVAL_SECONDS
                        try:
                            topics_of_this_check = self.get_subscription_topics()
                        except KafkaException as error:
                            # The broker did not answer the request for its topics. listen() goes
                            # on with the topics it has, and asks again after the interval.
                            logger.warning(
                                f'HopskotchAlertStream: the topics of the broker could not be fetched '
                                f'({type(error).__name__}: {error}).'
                            )
                            continue
                        if set(topics_of_this_check) != set(subscribed_topics):
                            changed_topics = topics_of_this_check
                            break
            finally:
                self._hop_consumer.close()
                self._hop_consumer = None

            # No changed topics: read() ended, because request_stop() stopped the consumer.
            if changed_topics is None:
                return
            logger.info(
                f'HopskotchAlertStream: the available topics have changed: {changed_topics}.'
            )
            subscribed_topics = changed_topics
