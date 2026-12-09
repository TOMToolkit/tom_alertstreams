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
from django.utils import timezone

logger = logging.getLogger(__name__)


class AlertStreamState(models.Model):
    """The dynamic configuration of one stream. There is one record for each ALERT_STREAMS entry.

    ``readstreams`` also writes to the record what it does with the stream (the fields from
    ``reported_status`` on). It writes a new report every few seconds while it runs.
    """

    class ReportedStatus(models.TextChoices):
        LISTENING = 'listening', 'listening'
        ERROR = 'error', 'error'  # listen() ended although no stop was requested; a person starts it again
        STOPPED = 'stopped', 'stopped'  # the stream is not active
        NO_TOPIC_HANDLER_MAPPINGS = 'no_topic_handler_mappings', 'no topic-handler mapping'

    stream_class_path = models.CharField(
        max_length=255,
        unique=True,
        help_text='The STREAM_CLASS_PATH of the stream\'s entry in ALERT_STREAMS: the dotted path of its stream class.',
    )
    active = models.BooleanField(default=True, help_text='Whether readstreams listens to this stream.')

    # Only readstreams writes the fields below (services/alert_stream_threads.py).
    reported_status = models.CharField(
        max_length=32,
        choices=ReportedStatus.choices,
        blank=True,
        default='',
        help_text='What readstreams does with the stream. Empty when readstreams has not reported.',
    )
    reported_status_time = models.DateTimeField(
        null=True, blank=True, help_text='When readstreams wrote the reported status.'
    )
    reported_status_valid_until = models.DateTimeField(
        null=True,
        blank=True,
        help_text='The reported status is valid until this time. A readstreams that runs writes a new one before it.',
    )
    last_error = models.TextField(blank=True, default='', help_text='The last exception that listen() raised.')
    last_error_time = models.DateTimeField(null=True, blank=True, help_text='When listen() raised it.')
    available_topics = models.JSONField(
        default=list,
        blank=True,
        help_text='The names of the topics of the broker. The admin offers them for the topic of a mapping.',
    )
    available_topics_time = models.DateTimeField(
        null=True, blank=True, help_text='When readstreams asked the broker for its topics.'
    )

    def __str__(self) -> str:
        return self.stream_class_path

    def reported_status_is_valid(self) -> bool:
        """Return whether ``reported_status`` says what readstreams does with the stream now.

        It does not when readstreams has not reported, or is no longer running.
        """
        return self.reported_status_valid_until is not None and timezone.now() < self.reported_status_valid_until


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
