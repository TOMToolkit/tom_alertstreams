"""The requests that ``readstreams`` makes to the Kafka broker of a stream.

write_available_topics() asks each broker for its topics, which the Django admin offers as
suggestions. It asks with get_available_topics() of the stream class, so it also writes the topics
of a stream class that reads from a service other than Kafka (Google Pub/Sub, for example).
"""
from __future__ import annotations

import logging

from django.conf import settings
from django.utils import timezone
from django.utils.module_loading import import_string

from tom_alertstreams.models import AlertStreamState

logger = logging.getLogger(__name__)


def write_available_topics() -> None:
    """Ask the broker of each ALERT_STREAMS entry for its topics and write them to the AlertStreamState record.

    ``readstreams`` calls this once, when it starts. The record of a stream is left as it is when
    its stream class does not list topics, and when the request fails.
    """
    for alert_streams_entry in settings.ALERT_STREAMS:
        stream_class_path = alert_streams_entry['STREAM_CLASS_PATH']
        stream_class = import_string(stream_class_path)

        # This stream is created only to ask for the topics. It has no topic handlers, and its
        # listen() is not called.
        alert_stream = stream_class(topic_handlers={}, **alert_streams_entry.get('OPTIONS', {}))
        try:
            available_topics = alert_stream.get_available_topics()
        except NotImplementedError:
            continue
        except Exception as error:
            # Whatever the client library raises (a broker that does not answer, credentials
            # that are refused), readstreams goes on without the suggestions of this stream.
            logger.warning(
                f'{stream_class.__qualname__}: the topics of the broker could not be fetched '
                f'({type(error).__name__}: {error}).'
            )
            continue

        # The names are stored in alphabetical order, which is the order the admin offers them in.
        AlertStreamState.objects.filter(stream_class_path=stream_class_path).update(
            available_topics=sorted(available_topics), available_topics_time=timezone.now()
        )
        logger.info(f'{stream_class.__qualname__}: the broker has {len(available_topics)} topics.')
