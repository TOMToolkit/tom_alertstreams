"""The stream class for GCN, the General Coordinates Network (https://gcn.nasa.gov).

The class needs the gcn-kafka client library, which is installed with the ``gcn`` extra::

    pip install "tom-alertstreams[gcn]"
"""
from __future__ import annotations

import logging
import threading
from typing import Any, ClassVar

from confluent_kafka import KafkaError, KafkaException
from gcn_kafka import Consumer
from gcn_kafka.core import get_config
from pydantic import BaseModel, Field

from tom_alertstreams.alertstreams.alertstream import AlertStream

logger = logging.getLogger(__name__)


class GCNConfig(BaseModel):
    """The OPTIONS of a GCNKafkaAlertStream entry in ALERT_STREAMS.

    Attributes:
        GCN_KAFKA_CLIENT_ID: The client ID that https://gcn.nasa.gov/quickstart issues.
        GCN_KAFKA_CLIENT_SECRET: The client secret issued with the client ID.
        DOMAIN: The GCN domain to connect to.
        KAFKA_CONFIG: confluent-kafka configuration properties, given to the consumer unchanged.
            Set ``group.id`` here. Without it, gcn-kafka generates a new group ID for each
            connection.
    """
    GCN_KAFKA_CLIENT_ID: str = Field(min_length=1)  # don't validate the emtpy string
    GCN_KAFKA_CLIENT_SECRET: str = Field(min_length=1)
    DOMAIN: str = 'gcn.nasa.gov'
    KAFKA_CONFIG: dict[str, Any] = {}


class GCNKafkaAlertStream(AlertStream):
    """Receives alerts from GCN with the gcn-kafka client (https://gcn.nasa.gov/docs/client).

    A handler receives each alert as bytes. The format of the bytes (JSON, VOEvent XML, text,
    binary) depends on the topic. The ``confluent_kafka.Message`` that held the alert is passed
    to the handler as the keyword argument ``message`` (for its key, timestamp and offset).

    An ALERT_STREAMS entry::

        {
            'STREAM_CLASS_PATH': 'tom_alertstreams.alertstreams.gcn.GCNKafkaAlertStream',
            'OPTIONS': {
                'GCN_KAFKA_CLIENT_ID': os.environ.get('GCN_KAFKA_CLIENT_ID', ''),
                'GCN_KAFKA_CLIENT_SECRET': os.environ.get('GCN_KAFKA_CLIENT_SECRET', ''),
                'KAFKA_CONFIG': {'group.id': 'my-tom'},
            },
        }
    """
    configuration_class = GCNConfig
    STREAM_NAME = 'gcn'
    DEFAULT_TOPICS = ('gcn.heartbeat',)
    config: GCNConfig  # specify type of this base class property in this subclass

    # listen() waits this long, at most, for its consumer to close.
    CLOSE_TIMEOUT_SECONDS: ClassVar[float] = 30.0

    def get_available_topics(self) -> list[str]:
        """Ask GCN for its topics."""
        # create a consumer for the purpose of listing the available topic
        gcn_consumer = Consumer(
            config=self.config.KAFKA_CONFIG,
            client_id=self.config.GCN_KAFKA_CLIENT_ID,
            client_secret=self.config.GCN_KAFKA_CLIENT_SECRET,
            domain=self.config.DOMAIN,
        )
        try:
            # list_topics() returns the metadata of the cluster. Its ``topics`` is a dict by topic name.
            cluster_metadata = gcn_consumer.list_topics(timeout=self.TOPIC_LIST_TIMEOUT_SECONDS)
        finally:
            gcn_consumer.close()
        return sorted(cluster_metadata.topics)

    def get_kafka_consumer_configuration(self) -> dict[str, Any]:
        """Return the configuration properties with which gcn-kafka connects this stream to GCN."""
        # get_config() is the function with which gcn-kafka's Consumer makes its properties from
        # these arguments. In the 'consumer' mode it generates a group ID when KAFKA_CONFIG has
        # none; in the 'admin' mode it does not, so the result then has no ``group.id``.
        return get_config(
            'admin',
            self.config.KAFKA_CONFIG,
            client_id=self.config.GCN_KAFKA_CLIENT_ID,
            client_secret=self.config.GCN_KAFKA_CLIENT_SECRET,
            domain=self.config.DOMAIN,
        )

    def listen(self) -> None:
        """Connect to GCN once and receive alerts until a stop is requested.

        After a stop request or an error, listen() ends within ``CLOSE_TIMEOUT_SECONDS``, also
        when the close() of its consumer does not return.

        Raises:
            confluent_kafka.KafkaException: If GCN's token server answers a request for a token
                and gives none (it does not accept the client ID and the client secret, or its
                rate limit is exceeded).
        """
        # first define the error call back function
        def raise_authentication_error(kafka_error: KafkaError) -> None:
            """Raise the error when it is an authentication error that GCN's token server answered with.

            This is the consumer's error callback, passed to the consumer in it's config.

            The consumer asks GCN's token server for a token when it connects, and for the next
            token before one expires. Each request that fails is an _AUTHENTICATION error; only
            the text of the error says why it failed.
            """
            if kafka_error.code() != KafkaError._AUTHENTICATION:
                return  # ignore non _AUTHENTICATION errors

            # warn about libcurl errors, but don't raise an exception
            libcurl_errors = (
                'Failed to connect', 'Could not resolve host', 'Connection timed out',
            )
            if any(text in kafka_error.str() for text in libcurl_errors):
                logger.warning(
                    f'GCNKafkaAlertStream: a request for a token did not arrive at the token server '
                    f'({kafka_error.str()}). The consumer asks again by itself.'
                )
                return

            raise KafkaException(kafka_error)  # raising will close the consumer

        gcn_consumer = Consumer(
            config={**self.config.KAFKA_CONFIG, 'error_cb': raise_authentication_error},
            client_id=self.config.GCN_KAFKA_CLIENT_ID,
            client_secret=self.config.GCN_KAFKA_CLIENT_SECRET,
            domain=self.config.DOMAIN,
        )
        try:
            gcn_consumer.subscribe(self.get_subscription_topics())

            while not self.stop_requested:
                # consume() returns a list, which is empty when no message arrived within the
                # timeout. So stop_requested is checked at least once a second.
                for message in gcn_consumer.consume(timeout=1.0):
                    kafka_error = message.error()
                    if kafka_error is not None:
                        # consume() also returns the client's errors as messages; error() is not
                        # None for those. Log the error and continue with the next message.
                        logger.error(f'GCNKafkaAlertStream: {kafka_error.name()}: {kafka_error.str()}')
                        continue

                    # The handlers get the alert's bytes, and the Message as a keyword argument.
                    self.dispatch_alert(message.topic(), message.value(), message=message)
        finally:
            # A consumer that is closed leaves its consumer group at once. close() has no timeout
            # argument, and on 2026-12-08 the close() of a GCN consumer did not return: its stream
            # was reported as "listening" for a day, and Ctrl-C did not end readstreams. So close()
            # is called in another thread, and listen() waits a limited time for that thread.
            # daemon=True: a close() that does not return does not keep the process running.
            close_thread = threading.Thread(target=gcn_consumer.close, daemon=True)
            close_thread.start()
            close_thread.join(timeout=self.CLOSE_TIMEOUT_SECONDS)
            if close_thread.is_alive():
                logger.warning(
                    f'GCNKafkaAlertStream: close() of the consumer has not returned after '
                    f'{self.CLOSE_TIMEOUT_SECONDS:g} seconds. listen() ends without it; the unclosed '
                    f'consumer stays in the process until readstreams ends.'
                )
