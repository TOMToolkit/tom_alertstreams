"""The dynamic part of a stream's configuration: whether it is active, and its topic-handler mappings.

- The static part of a stream's configuration (its class and the class's OPTIONS) is the stream's
  entry in ``settings.ALERT_STREAMS``.
- The dynamic part is in the two models of this module. The properties of these models can be changed
  in Django's admin interface and picked up by ``readstreams`` as it runs.

A static ``ALERT_STREAMS`` entry and a dynamic ``AlertStreamState`` record describe the same stream
when the entry's ``STREAM_CLASS_PATH`` is the record's ``stream_class_path``.
"""
from __future__ import annotations

import logging

from django.conf import settings
from django.db import models, transaction
from django.utils.module_loading import import_string

from tom_alertstreams.alert_handler_registry import get_alert_handler_path
from tom_alertstreams.alert_handlers import log_alert

logger = logging.getLogger(__name__)


class AlertStreamState(models.Model):
    """The dynamic configuration of one stream. There is one record for each ALERT_STREAMS entry."""
    stream_class_path = models.CharField(
        max_length=255,
        unique=True,
        help_text='The STREAM_CLASS_PATH of the stream\'s entry in ALERT_STREAMS: the dotted path of its stream class.',
    )
    active = models.BooleanField(default=True, help_text='Whether readstreams listens to this stream.')

    def __str__(self) -> str:
        return self.stream_class_path


class TopicHandlerMapping(models.Model):
    """One topic of a stream, and one handler for the alerts that arrive on that topic.

    A stream subscribes to each topic that has a mapping. Several mappings with the same topic
    give that topic several handlers.
    """
    stream_state = models.ForeignKey(
        AlertStreamState,
        on_delete=models.CASCADE,
        related_name='topic_handler_mappings',
    )
    topic = models.CharField(
        max_length=255,
        help_text='A topic name, or a pattern for a stream class that accepts patterns.',
    )
    handler = models.CharField(max_length=255, help_text='The dotted path of a registered alert handler.')

    class Meta:
        constraints = [
            models.UniqueConstraint(
                fields=['stream_state', 'topic', 'handler'],
                name='unique_topic_and_handler_for_each_stream',
            ),
        ]
        # A stream's mappings are read in the order they were created. That is the order in which
        # the handlers of one topic are called, and the order in which a stream class that accepts
        # patterns tries them (see HopskotchAlertStream.get_handlers_for_topic()).
        ordering = ['id']

    def __str__(self) -> str:
        return f'{self.topic}: {self.handler}'


def create_missing_alert_stream_states() -> None:
    """Create the AlertStreamState record of each ALERT_STREAMS entry that has none.

    A new record is active. It gets one mapping to the ``log_alert`` handler for each topic in
    the ``DEFAULT_TOPICS`` of its stream class, so a new stream logs alerts before anyone has
    given it a mapping. An existing record is not changed, so a default mapping that was deleted
    is not created again.
    """
    log_alert_path = get_alert_handler_path(log_alert)

    for alert_streams_entry in settings.ALERT_STREAMS:
        stream_class_path = alert_streams_entry['STREAM_CLASS_PATH']

        # The record and its default mappings are created together or not at all.
        with transaction.atomic():
            alert_stream_state, was_created = AlertStreamState.objects.get_or_create(
                stream_class_path=stream_class_path
            )
            if not was_created:
                continue

            default_topics = import_string(stream_class_path).DEFAULT_TOPICS
            TopicHandlerMapping.objects.bulk_create([
                TopicHandlerMapping(stream_state=alert_stream_state, topic=topic, handler=log_alert_path)
                for topic in default_topics
            ])

        logger.info(
            f'Created the AlertStreamState record of {stream_class_path}, with a mapping to log_alert '
            f'for each of its default topics: {list(default_topics)}.'
        )
