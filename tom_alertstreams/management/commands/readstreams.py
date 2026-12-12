import datetime
import logging
import signal
import time

from confluent_kafka import KafkaException

from django.conf import settings
from django.core.management.base import BaseCommand, CommandError, CommandParser
from django.db import close_old_connections
from django.utils import timezone

from tom_alertstreams.alert_handler_registry import get_alert_handler_path
from tom_alertstreams.alert_handlers import log_alert
from tom_alertstreams.models import AlertStreamState
from tom_alertstreams.services.alert_stream_states import (
    add_topic_handler_mapping,
    create_missing_alert_stream_states,
    delete_topic_handler_mappings,
    get_stream_class_paths,
    set_stream_active,
)
from tom_alertstreams.services.alert_stream_threads import (
    AlertStreamThread,
    invalidate_reported_statuses,
    start_and_stop_alert_stream_threads,
    stop_alert_stream_threads,
    write_reported_statuses,
)
from tom_alertstreams.services.configuration_checks import find_configuration_problems
from tom_alertstreams.services.kafka import (
    ConsumerGroupOffsets,
    get_kafka_consumer_configuration_for_offset_change,
    get_kafka_consumer_configuration_of_stream,
    write_available_topics,
)


logger = logging.getLogger(__name__)


class Command(BaseCommand):
    help = 'Consume alerts from the alert streams configured in the settings.py ALERT_STREAMS'

    requires_migrations_checks = True  # mimic runserver migration check behavior

    def add_arguments(self, parser: CommandParser) -> None:
        """Add the sub-commands. With no sub-command, readstreams listens to the streams."""
        subcommand_parsers = parser.add_subparsers(dest='subcommand')
        subcommand_parsers.add_parser(
            'check', help='Print the problems in the alert stream configuration, then exit.'
        )
        list_parser = subcommand_parsers.add_parser(
            'list', help='Print the state of each alert stream and its topic-handler mappings, then exit.'
        )
        list_parser.add_argument(
            '--offsets', action='store_true',
            help='Also print, for each topic of a mapping, the offset that the Kafka broker stores for the '
                 'consumer group of the stream, and the latest offset of the topic. Each run connects one new '
                 'client to the broker of each stream. GCN limits how often a new client may connect.',
        )
        subcommand_parsers.add_parser(
            'refresh-topics',
            help='Ask the broker of each alert stream for its topics, which the Django admin offers as '
                 'suggestions, then exit. A readstreams that is listening is not interrupted. When readstreams '
                 'starts, it asks a broker only if the topics were written more than 24 hours ago.',
        )
        set_offset_parser = subcommand_parsers.add_parser(
            'set-offset',
            help='Change the offsets that the Kafka broker stores for the consumer group of one stream, '
                 'for one topic, then exit.',
        )
        set_offset_parser.add_argument(
            'stream_class_path', help='The STREAM_CLASS_PATH of the stream, as "readstreams list" prints it.'
        )
        set_offset_parser.add_argument('topic', help='The topic whose stored offsets are changed.')
        set_offset_parser.add_argument(
            'position', choices=['earliest', 'latest'],
            help='earliest: the stream then receives every alert that the broker still has. '
                 'latest: the stream then receives only the alerts that are published after the change.',
        )
        set_offset_parser.add_argument(
            '--no-input', action='store_false', dest='interactive', help='Do not ask for confirmation.'
        )
        set_active_parser = subcommand_parsers.add_parser(
            'set-active',
            help='Set one alert stream active, then exit. A readstreams that is running applies the change '
                 'within a few seconds.',
        )
        set_active_parser.add_argument(
            'stream_class_path', help='The STREAM_CLASS_PATH of the stream, as "readstreams list" prints it.'
        )
        set_inactive_parser = subcommand_parsers.add_parser(
            'set-inactive',
            help='Set one alert stream inactive, then exit. A readstreams that is running applies the change '
                 'within a few seconds.',
        )
        set_inactive_parser.add_argument(
            'stream_class_path', help='The STREAM_CLASS_PATH of the stream, as "readstreams list" prints it.'
        )
        add_mapping_parser = subcommand_parsers.add_parser(
            'add-mapping',
            help='Give one alert stream a topic-handler mapping, then exit. A readstreams that is running '
                 'applies the change within a few seconds.',
        )
        add_mapping_parser.add_argument(
            'stream_class_path', help='The STREAM_CLASS_PATH of the stream, as "readstreams list" prints it.'
        )
        add_mapping_parser.add_argument('topic', help='The topic of the mapping.')
        add_mapping_parser.add_argument(
            'handler', nargs='?', default=get_alert_handler_path(log_alert),
            help='The dotted path of a registered alert handler. Default: %(default)s.',
        )
        delete_mapping_parser = subcommand_parsers.add_parser(
            'delete-mapping',
            help='Delete the topic-handler mappings of one topic from one alert stream, then exit. A readstreams '
                 'that is running applies the change within a few seconds.',
        )
        delete_mapping_parser.add_argument(
            'stream_class_path', help='The STREAM_CLASS_PATH of the stream, as "readstreams list" prints it.'
        )
        delete_mapping_parser.add_argument('topic', help='The topic whose mappings are deleted.')
        delete_mapping_parser.add_argument(
            'handler', nargs='?',
            help='Delete only the mapping of the topic to this handler. Default: every mapping of the topic.',
        )

    def print_configuration_problems(self) -> None:
        """Print each problem that the configuration checks find.

        Raises:
            CommandError: If a problem is an error. Django then ends the command with exit status 1.
        """
        configuration_problems = find_configuration_problems()
        for configuration_problem in configuration_problems:
            self.stdout.write(str(configuration_problem))
        if not configuration_problems:
            self.stdout.write('The alert stream configuration has no problems.')
        self.stdout.flush()  # flush output buffer when stdout is not a terminal

        if any(configuration_problem.is_serious() for configuration_problem in configuration_problems):
            raise CommandError('The alert stream configuration has errors.')

    def print_alert_stream_states(self, with_offsets: bool) -> None:
        """Print, for each ALERT_STREAMS entry, what its AlertStreamState record says about the stream.

        Args:
            with_offsets: Whether the broker of each stream is asked for the offsets of the
                topics in the stream's mappings.
        """
        stream_class_paths = get_stream_class_paths()
        if not stream_class_paths:
            # The setting is missing or empty, or its entries have another key (tom_alertstreams 1.x
            # read NAME). Without this line the command would print nothing.
            self.stdout.write(
                'The settings have no ALERT_STREAMS entry with a STREAM_CLASS_PATH. '
                '"readstreams check" checks the alert stream configuration.'
            )

        alert_stream_states = {
            alert_stream_state.stream_class_path: alert_stream_state
            for alert_stream_state in AlertStreamState.objects.prefetch_related('topic_handler_mappings')
        }

        time_format = '%Y-%m-%d %H:%M:%S %Z'  # in the time zone of the TIME_ZONE setting

        # The streams of ALERT_STREAMS that have a record, in the order of the setting.
        for stream_class_path in stream_class_paths:
            alert_stream_state = alert_stream_states.get(stream_class_path)
            if alert_stream_state is None:
                continue
            self.stdout.write(stream_class_path)
            self.stdout.write(f'    active: {"yes" if alert_stream_state.active else "no"}')

            # The reported status, or when readstreams last reported.
            reported_status_time = alert_stream_state.reported_status_time
            if alert_stream_state.reported_status_is_valid():
                reported_status = alert_stream_state.get_reported_status_display()
                seconds_since_report = (timezone.now() - reported_status_time).total_seconds()
                status_text = f'{reported_status} (reported {seconds_since_report:.0f} s ago)'
            elif reported_status_time is None:
                status_text = 'no report (readstreams has not reported)'
            else:
                last_report_time = timezone.localtime(reported_status_time).strftime(time_format)
                status_text = f'no report (readstreams last reported at {last_report_time})'
            self.stdout.write(f'    status: {status_text}')

            if alert_stream_state.last_error_time is not None:
                last_error_time = timezone.localtime(alert_stream_state.last_error_time).strftime(time_format)
                self.stdout.write(f'    last error: {last_error_time}  {alert_stream_state.last_error}')

            for topic_handler_mapping in alert_stream_state.topic_handler_mappings.all():
                self.stdout.write(f'    {topic_handler_mapping.topic} -> {topic_handler_mapping.handler}')

            if with_offsets:
                self.print_offsets(alert_stream_state)

        # The entries that have no record, and the records that have no entry.
        stream_class_paths_with_no_record = [
            stream_class_path for stream_class_path in stream_class_paths
            if stream_class_path not in alert_stream_states
        ]
        if stream_class_paths_with_no_record:
            self.stdout.write('\nALERT_STREAMS entries with no state record (readstreams creates it when it starts):')
            for stream_class_path in stream_class_paths_with_no_record:
                self.stdout.write(f'    {stream_class_path}')

        stream_class_paths_with_no_entry = [
            stream_class_path for stream_class_path in alert_stream_states
            if stream_class_path not in stream_class_paths
        ]
        if stream_class_paths_with_no_entry:
            self.stdout.write('\nState records with no ALERT_STREAMS entry (readstreams does not read them):')
            for stream_class_path in stream_class_paths_with_no_entry:
                self.stdout.write(f'    {stream_class_path}')

    def print_offsets(self, alert_stream_state: AlertStreamState) -> None:
        """Print the stored offset and the latest offset of each partition of each topic in a stream's mappings.

        The stored offset is the one that the broker stores for the stream's consumer group: the
        stream continues from it when it next connects. Where offsets cannot be read, the reason
        is printed.
        """
        # Each topic once, in the order of the mappings. A stream with no mapping connects to no broker.
        topics = list(dict.fromkeys(
            topic_handler_mapping.topic for topic_handler_mapping in alert_stream_state.topic_handler_mappings.all()
        ))
        if not topics:
            return

        # One ConsumerGroupOffsets, so one connection to the broker, reads the offsets of every topic.
        try:
            consumer_group_offsets = ConsumerGroupOffsets(
                get_kafka_consumer_configuration_of_stream(alert_stream_state.stream_class_path)
            )
        except (ValueError, NotImplementedError) as error:
            # The stream has no group ID, or its class supplies no Kafka configuration.
            self.stdout.write(f'    offsets: not read. {error}')
            return

        self.stdout.write(f'    offsets of consumer group {consumer_group_offsets.group_id}:')
        for topic in topics:
            try:
                stored_offsets, latest_offsets = consumer_group_offsets.get_stored_and_new_offsets(topic, 'latest')
            except ValueError as error:
                # The broker has no topic with this name (the topic of a mapping can be a pattern).
                self.stdout.write(f'        {topic}: not read. {error}')
                continue
            except KafkaException as error:
                # The broker did not answer or did not accept the credentials: the other topics are not asked.
                self.stdout.write(f'        {topic}: not read. {error}')
                return

            for stored_offset, latest_offset in zip(stored_offsets, latest_offsets):
                # An offset below 0 is confluent-kafka's value for a partition with no stored offset.
                stored_offset_text = stored_offset.offset if stored_offset.offset >= 0 else 'none'
                self.stdout.write(
                    f'        {topic} partition {latest_offset.partition}: stored offset {stored_offset_text}, '
                    f'latest offset {latest_offset.offset}'
                )

    def refresh_topics(self) -> None:
        """Ask every broker for its topics, and print how many topics the record of each stream then has."""
        write_available_topics(max_age=datetime.timedelta(0))  # no topics are that new: every broker is asked

        # A request that failed left the record as it was, and is in the log as a warning.
        alert_stream_states = AlertStreamState.objects.filter(
            stream_class_path__in=get_stream_class_paths()
        ).order_by('stream_class_path')
        for alert_stream_state in alert_stream_states:
            if alert_stream_state.available_topics_time is None:
                self.stdout.write(f'{alert_stream_state.stream_class_path}: no topics written')
            else:
                written_time = timezone.localtime(alert_stream_state.available_topics_time)
                self.stdout.write(
                    f'{alert_stream_state.stream_class_path}: {len(alert_stream_state.available_topics)} topics, '
                    f'written {written_time:%Y-%m-%d %H:%M:%S %Z}'
                )

    def set_offset(self, stream_class_path: str, topic: str, position: str, interactive: bool) -> None:
        """Change the offsets that the broker stores for the consumer group of one stream, for one topic.

        The stored and the new offset of each partition are printed first. The offsets are changed
        when the person who runs the command types 'yes', or when ``interactive`` is False.

        Raises:
            ValueError, RuntimeError, confluent_kafka.KafkaException: If the offsets are not read
                or not changed; the message says why.
        """
        # One ConsumerGroupOffsets, so one connection to the broker, reads the offsets and changes them.
        consumer_group_offsets = ConsumerGroupOffsets(
            get_kafka_consumer_configuration_for_offset_change(stream_class_path)
        )
        stored_offsets, new_offsets = consumer_group_offsets.get_stored_and_new_offsets(topic, position)

        # Print the stored and the new offset of each partition of the topic.
        self.stdout.write(f'Topic {topic}, consumer group {consumer_group_offsets.group_id}:')
        for stored_offset, new_offset in zip(stored_offsets, new_offsets):
            # An offset below 0 is confluent-kafka's value for a partition with no stored offset.
            stored_offset_text = stored_offset.offset if stored_offset.offset >= 0 else 'none'
            self.stdout.write(
                f'    partition {new_offset.partition}: stored offset {stored_offset_text}, '
                f'new offset {new_offset.offset} ({position})'
            )

        if position == 'earliest':
            number_of_alerts_received_again = sum(
                stored_offset.offset - new_offset.offset
                for stored_offset, new_offset in zip(stored_offsets, new_offsets)
                if stored_offset.offset > new_offset.offset
            )
            self.stdout.write(
                f'Alerts that the handlers of the topic then receive for the second time: '
                f'{number_of_alerts_received_again}'
            )

        if interactive:
            answer = input("Type 'yes' to change the stored offsets, or anything else to leave them: ")
            if answer != 'yes':
                self.stdout.write('The stored offsets are not changed.')
                return

        consumer_group_offsets.set_offsets(new_offsets)
        self.stdout.write('The broker has stored the new offsets. The stream starts from them when it next connects.')

    def add_mapping(self, stream_class_path: str, topic: str, handler_path: str) -> None:
        """Give one stream a topic-handler mapping, and print whether the stream already had it.

        Raises:
            ValueError: If the mapping is refused; the message says why.
        """
        if add_topic_handler_mapping(stream_class_path, topic, handler_path):
            self.stdout.write(
                f'{stream_class_path} has the new mapping {topic} -> {handler_path}. A running readstreams '
                f'applies the change within a few seconds.'
            )
        else:
            self.stdout.write(f'{stream_class_path} already has the mapping {topic} -> {handler_path}.')

    def delete_mapping(self, stream_class_path: str, topic: str, handler_path: str | None) -> None:
        """Delete mappings of one topic from one stream, and print how many were deleted.

        Raises:
            ValueError: If no AlertStreamState record has the stream class path.
        """
        number_of_deleted_mappings = delete_topic_handler_mappings(stream_class_path, topic, handler_path)
        self.stdout.write(f'Mappings of topic {topic} deleted from {stream_class_path}: {number_of_deleted_mappings}.')
        if number_of_deleted_mappings > 0:
            self.stdout.write('A running readstreams applies the change within a few seconds.')

    def handle(self, *args, **options):
        # 1. Check for and execute sub-commands...
        if options['subcommand'] == 'check':
            self.print_configuration_problems()
            return
        if options['subcommand'] == 'list':
            if options['offsets']:
                self.print_configuration_problems()  # --offsets creates each stream from its ALERT_STREAMS entry
            self.print_alert_stream_states(with_offsets=options['offsets'])
            return
        if options['subcommand'] == 'refresh-topics':
            self.print_configuration_problems()  # refresh-topics creates each stream from its ALERT_STREAMS entry
            self.refresh_topics()
            return
        if options['subcommand'] == 'set-offset':
            self.print_configuration_problems()  # set-offset creates the stream from its ALERT_STREAMS entry
            try:
                self.set_offset(
                    options['stream_class_path'], options['topic'], options['position'], options['interactive']
                )
            except (ValueError, RuntimeError, KafkaException) as error:
                # What tom_alertstreams.services.kafka raises when it refuses, and what the client
                # library raises for an answer of the broker. NotImplementedError (a stream class
                # with no Kafka configuration) is a RuntimeError.
                raise CommandError(str(error)) from error
            return
        if options['subcommand'] in ('set-active', 'set-inactive'):
            active = options['subcommand'] == 'set-active'
            try:
                set_stream_active(options['stream_class_path'], active)
            except ValueError as error:  # no record has that stream class path
                raise CommandError(str(error)) from error
            self.stdout.write(
                f'{options["stream_class_path"]} is set {"active" if active else "inactive"}. A running readstreams '
                f'applies the change within a few seconds; "readstreams list" prints the new status.'
            )
            return
        if options['subcommand'] == 'add-mapping':
            try:
                self.add_mapping(options['stream_class_path'], options['topic'], options['handler'])
            except ValueError as error:  # no record has that stream class path, or the handler is not registered
                raise CommandError(str(error)) from error
            return
        if options['subcommand'] == 'delete-mapping':
            try:
                self.delete_mapping(options['stream_class_path'], options['topic'], options['handler'])
            except ValueError as error:  # no record has that stream class path
                raise CommandError(str(error)) from error
            return

        # 2. No sub-command: listen to the streams until Ctrl-C or SIGTERM.
        self.print_configuration_problems()
        create_missing_alert_stream_states()
        # For the suggestions of the Django admin. A broker whose topics were written less than 24
        # hours ago (the default max_age) is not asked; ``readstreams refresh-topics`` asks it.
        write_available_topics()

        # SIGTERM (sent by ``kill``, ``docker stop`` and systemd) is handled as Ctrl-C is:
        # with this handler, Python raises KeyboardInterrupt in this thread.
        signal.signal(signal.SIGTERM, signal.default_int_handler)

        # A change that an admin user makes to a stream is applied within this time.
        state_read_interval_seconds = getattr(settings, 'ALERT_STREAMS_STATE_READ_INTERVAL_SECONDS', 5)

        alert_stream_threads: dict[str, AlertStreamThread] = {}  # stream class path -> its running thread
        try:
            while True:
                # The two calls to close_old_connections() work similarly to the calls that Django
                # makes before and after a web request (i.e. the Django way to manage db connections).
                close_old_connections()  # closes connections older than CONN_MAX_AGE

                start_and_stop_alert_stream_threads(alert_stream_threads)
                # The report is valid for three read intervals, so one late pass does not end its validity.
                write_reported_statuses(alert_stream_threads, report_valid_seconds=3 * state_read_interval_seconds)

                # when CONN_MAX_AGE = 0 (the default), close the connection just used.
                close_old_connections()  # connections younger than CONN_MAX_AGE left open
                time.sleep(state_read_interval_seconds)
        except KeyboardInterrupt:
            logger.info('Stopping the alert streams.')
        finally:
            # Each stream closes its client, and so leaves its consumer group, before the process ends.
            stop_alert_stream_threads(alert_stream_threads)
            invalidate_reported_statuses()  # the last report says "listening", and no stream is now
