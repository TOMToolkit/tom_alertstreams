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

from django.db import models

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
