"""The threads in which ``readstreams`` listens to the streams: one thread for each stream."""
from __future__ import annotations

import datetime
import logging
import threading

from django.conf import settings
from django.utils import timezone
from django.utils.module_loading import import_string

from tom_alertstreams.alert_handler_registry import AlertHandler, registered_alert_handlers
from tom_alertstreams.alertstreams.alertstream import AlertStream
from tom_alertstreams.models import AlertStreamState
from tom_alertstreams.services.alert_stream_states import get_options_of_stream, get_stream_class_paths

logger = logging.getLogger(__name__)


class AlertStreamThread(threading.Thread):
    """Calls the listen() of one AlertStream, once.

    The thread ends when listen() returns or raises. readstreams does not call listen() again:
    most failures of listen() need a person (credentials that are refused, a topic that does
    not exist), and each new call is a new client of the broker. A stream whose listen() ended
    although no stop was requested is reported as ``error`` until a person starts it again
    (see start_and_stop_alert_stream_threads()).
    """

    def __init__(self, alert_stream: AlertStream) -> None:
        # daemon=True: the thread does not keep the process running when readstreams ends.
        super().__init__(name=type(alert_stream).__qualname__, daemon=True)
        self.alert_stream = alert_stream

        # What write_reported_statuses() reads. listen_failed is True when listen() has ended
        # although no stop was requested: it raised, or it returned.
        self.listen_failed = False
        self.last_error = ''
        self.last_error_time: datetime.datetime | None = None

    def run(self) -> None:
        """Call listen(). Keep the error when it raises or returns although no stop was requested."""
        subclass_name = type(self.alert_stream).__qualname__
        # The end of the one log record that is written for a stream that has ended by itself.
        how_to_start_again = (
            'The stream has ended. To start it again, set it inactive in the Django admin, wait for the '
            'status "stopped", and set it active; or restart readstreams.'
        )

        try:
            self.alert_stream.listen()
        except Exception as error:
            error_text = f'{type(error).__name__}: {error}'
            # logger.exception() adds the traceback to the log record.
            if self.alert_stream.stop_requested:
                # The stream was being stopped: it has not ended by itself, and no person has to start it.
                logger.exception(f'{subclass_name}: after a stop was requested, listen() raised {error_text}.')
                return
            self.last_error = error_text
            logger.exception(f'{subclass_name}: listen() raised {self.last_error}. {how_to_start_again}')
        else:
            if self.alert_stream.stop_requested:
                logger.info(f'{subclass_name}: stopped.')
                return
            self.last_error = 'listen() returned although no stop was requested'
            logger.error(f'{subclass_name}: {self.last_error}. {how_to_start_again}')

        self.last_error_time = timezone.now()
        self.listen_failed = True


def start_and_stop_alert_stream_threads(alert_stream_threads: dict[str, AlertStreamThread]) -> None:
    """Start and stop threads so that the running streams are those of the AlertStreamState records.

    ``readstreams`` calls this every few seconds. Each stream is in one of three states. A call
    reads the record of each stream and follows the arrows whose label fits the record::

        +---------------+   inactive, or its mappings changed   +-----------+
        |   listening   | ------------------------------------> |  stopped  |
        | listen() runs | <------------------------------------ | no thread |
        +---------------+   active, with a mapping              +-----------+
                |                                                     ^
                | listen() ends by itself                             |
                | (in AlertStreamThread.run(), not here)              |
                v                                                     |
        +--------------------+   inactive, or its mappings changed    |
        |       error        | ---------------------------------------+
        | listen() has ended |
        +--------------------+

    - No arrow goes from ``error`` to ``listening``. listen() is not called again, so a stream
      stays in ``error`` until a person changes its record.
    - When the mappings have changed, both arrows are followed: the stream is stopped, and a new
      stream is started with the new mappings.
    - The arrow from ``listening`` to ``stopped`` takes two calls: the first asks the stream to
      stop, and the second removes its thread when listen() has returned.

    Args:
        alert_stream_threads: The thread of each stream that was started, by stream class path.
            This function adds and removes threads. The caller starts with an empty dict and
            passes the same dict in each call.
    """
    alert_stream_states = AlertStreamState.objects.filter(
        stream_class_path__in=get_stream_class_paths()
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

        # A stream that has a thread: leave it when it was started with the wanted topic handlers.
        # That also leaves a stream whose listen() has ended by itself. Else ask it to stop.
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
                topic_handlers=wanted_topic_handlers, **get_options_of_stream(stream_class_path)
            )
            alert_stream_threads[stream_class_path] = AlertStreamThread(alert_stream)
            alert_stream_threads[stream_class_path].start()
            logger.info(f'{stream_class.__qualname__}: started, with the topics {list(wanted_topic_handlers)}.')


def write_reported_statuses(alert_stream_threads: dict[str, AlertStreamThread], report_valid_seconds: float) -> None:
    """Write to the AlertStreamState record of each ALERT_STREAMS entry what ``readstreams`` does with the stream.

    ``readstreams`` calls this after each call of start_and_stop_alert_stream_threads().

    Args:
        alert_stream_threads: The dict that start_and_stop_alert_stream_threads() fills.
        report_valid_seconds: How long this report is valid. The caller makes the next call before
            that time has passed.
    """
    report_time = timezone.now()
    stream_class_paths = [alert_streams_entry['STREAM_CLASS_PATH'] for alert_streams_entry in settings.ALERT_STREAMS]

    for alert_stream_state in AlertStreamState.objects.filter(stream_class_path__in=stream_class_paths):
        alert_stream_thread = alert_stream_threads.get(alert_stream_state.stream_class_path)

        # The status. A stream with no thread is not active, or it is active and has no mapping to use.
        if alert_stream_thread is not None:
            listen_failed = alert_stream_thread.listen_failed
            reported_status = (
                AlertStreamState.ReportedStatus.ERROR if listen_failed else AlertStreamState.ReportedStatus.LISTENING
            )
        elif alert_stream_state.active:
            reported_status = AlertStreamState.ReportedStatus.NO_TOPIC_HANDLER_MAPPINGS
        else:
            reported_status = AlertStreamState.ReportedStatus.STOPPED

        reported_values = {
            'reported_status': reported_status,
            'reported_status_time': report_time,
            'reported_status_valid_until': report_time + datetime.timedelta(seconds=report_valid_seconds),
        }
        # The last error of the record is replaced only by an error of the thread that runs now.
        if alert_stream_thread is not None and alert_stream_thread.last_error_time is not None:
            reported_values['last_error'] = alert_stream_thread.last_error
            reported_values['last_error_time'] = alert_stream_thread.last_error_time

        # update() writes these columns only. A change of ``active`` that an admin user saves at
        # this moment is not replaced with the value that was read above.
        AlertStreamState.objects.filter(pk=alert_stream_state.pk).update(**reported_values)


def invalidate_reported_statuses() -> None:
    """Write that the reported status of each ALERT_STREAMS entry is no longer valid.

    ``readstreams`` calls this when it ends, after the streams have stopped. Without it, the last
    report stays valid until the time that was written with it.
    """
    stream_class_paths = [alert_streams_entry['STREAM_CLASS_PATH'] for alert_streams_entry in settings.ALERT_STREAMS]
    AlertStreamState.objects.filter(stream_class_path__in=stream_class_paths).update(
        reported_status_valid_until=timezone.now()
    )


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
