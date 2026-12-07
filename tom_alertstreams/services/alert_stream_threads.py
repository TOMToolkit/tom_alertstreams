"""The threads in which ``readstreams`` listens to the streams: one thread for each stream."""
from __future__ import annotations

import logging
import threading

from django.conf import settings
from django.utils.module_loading import import_string

from tom_alertstreams.alert_handler_registry import AlertHandler, registered_alert_handlers
from tom_alertstreams.alertstreams.alertstream import AlertStream
from tom_alertstreams.models import AlertStreamState

logger = logging.getLogger(__name__)


class AlertStreamThread(threading.Thread):
    """Calls the listen() of one AlertStream until the stream is asked to stop."""

    def __init__(self, alert_stream: AlertStream) -> None:
        # daemon=True: the thread does not keep the process running when readstreams ends.
        super().__init__(name=type(alert_stream).__qualname__, daemon=True)
        self.alert_stream = alert_stream

    def run(self) -> None:
        """Call listen(). When it raises, or returns although no stop was requested, call it again after a delay."""
        subclass_name = type(self.alert_stream).__qualname__
        restart_delay_seconds = self.alert_stream.RESTART_DELAY_SECONDS

        while not self.alert_stream.stop_requested:
            try:
                self.alert_stream.listen()
            except Exception as error:
                logger.exception(f'{subclass_name}: listen() raised {type(error).__name__}: {error}')

            if not self.alert_stream.stop_requested:
                logger.warning(f'{subclass_name}: listen() ended. It is called again in {restart_delay_seconds} s.')
                self.alert_stream.wait_for_stop(restart_delay_seconds)

        logger.info(f'{subclass_name}: stopped.')


def start_and_stop_alert_stream_threads(alert_stream_threads: dict[str, AlertStreamThread]) -> None:
    """Start and stop threads so that the running streams are those of the AlertStreamState records.

    ``readstreams`` calls this every few seconds. For each ALERT_STREAMS entry:

    - A stream is started when its record is active and has a topic-handler mapping.
    - A running stream is asked to stop when its record is no longer active or its mappings have
      changed. A later call, made after its listen() has returned, starts it with the new mappings.

    Args:
        alert_stream_threads: The thread of each running stream, by stream class path. This
            function adds and removes threads. The caller starts with an empty dict and passes
            the same dict in each call.
    """
    options_by_stream_class_path = {
        alert_streams_entry['STREAM_CLASS_PATH']: alert_streams_entry.get('OPTIONS', {})
        for alert_streams_entry in settings.ALERT_STREAMS
    }
    alert_stream_states = AlertStreamState.objects.filter(
        stream_class_path__in=options_by_stream_class_path.keys()
    ).prefetch_related('topic_handler_mappings')

    for alert_stream_state in alert_stream_states:
        stream_class_path = alert_stream_state.stream_class_path

        # The topic handlers the stream should be listening with. Empty: it should not be listening.
        wanted_topic_handlers: dict[str, list[AlertHandler]] = {}
        if alert_stream_state.active:
            for topic_handler_mapping in alert_stream_state.topic_handler_mappings.all():
                # A mapping whose handler is not registered is not used.
                # ``readstreams check`` reports it (tom_alertstreams.W002).
                if topic_handler_mapping.handler in registered_alert_handlers:
                    wanted_topic_handlers.setdefault(topic_handler_mapping.topic, []).append(
                        registered_alert_handlers[topic_handler_mapping.handler]
                    )

        # A running stream: leave it when it listens with the wanted topic handlers. Else ask it to stop.
        alert_stream_thread = alert_stream_threads.get(stream_class_path)
        if alert_stream_thread is not None:
            # The comparison includes the order of the topics (the order of Hopskotch's patterns).
            running_topic_handlers = alert_stream_thread.alert_stream.alert_handlers
            listens_with_wanted_topic_handlers = (
                list(running_topic_handlers.items()) == list(wanted_topic_handlers.items())
            )
            # A stream that an earlier call asked to stop is not left, even when its record has the
            # former mappings again: its listen() returns, and a new stream has to be started.
            if listens_with_wanted_topic_handlers and not alert_stream_thread.alert_stream.stop_requested:
                continue

            # The request is made in each call until the thread has ended, because a request can
            # have no effect: HopskotchAlertStream.request_stop() stops only a consumer that is open.
            alert_stream_thread.alert_stream.request_stop()
            if alert_stream_thread.is_alive():
                continue
            del alert_stream_threads[stream_class_path]

        # A stream that is not running: start it when it has topic handlers.
        if wanted_topic_handlers:
            stream_class = import_string(stream_class_path)
            alert_stream = stream_class(
                topic_handlers=wanted_topic_handlers, **options_by_stream_class_path[stream_class_path]
            )
            alert_stream_threads[stream_class_path] = AlertStreamThread(alert_stream)
            alert_stream_threads[stream_class_path].start()
            logger.info(f'{stream_class.__qualname__}: started, with the topics {list(wanted_topic_handlers)}.')


def stop_alert_stream_threads(alert_stream_threads: dict[str, AlertStreamThread]) -> None:
    """Ask each running stream to stop, and wait until every thread has ended.

    Args:
        alert_stream_threads: The dict that start_and_stop_alert_stream_threads() fills.
    """
    while any(alert_stream_thread.is_alive() for alert_stream_thread in alert_stream_threads.values()):
        # The requests are repeated, as in start_and_stop_alert_stream_threads().
        for alert_stream_thread in alert_stream_threads.values():
            alert_stream_thread.alert_stream.request_stop()
        for alert_stream_thread in alert_stream_threads.values():
            alert_stream_thread.join(timeout=1.0)
