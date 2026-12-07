import logging
import signal
import time

from django.conf import settings
from django.core.management.base import BaseCommand, CommandError, CommandParser
from django.db import close_old_connections

from tom_alertstreams.services.alert_stream_states import create_missing_alert_stream_states
from tom_alertstreams.services.alert_stream_threads import (
    AlertStreamThread,
    start_and_stop_alert_stream_threads,
    stop_alert_stream_threads,
)
from tom_alertstreams.services.configuration_checks import find_configuration_problems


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

    def handle(self, *args, **options):
        # 1. Check for and execute sub-commands...
        if options['subcommand'] == 'check':
            self.print_configuration_problems()
            return

        # 2. No sub-command: listen to the streams until Ctrl-C or SIGTERM.
        self.print_configuration_problems()
        create_missing_alert_stream_states()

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

                # when CONN_MAX_AGE = 0 (the default), close the connection just used.
                close_old_connections()  # connections younger than CONN_MAX_AGE left open
                time.sleep(state_read_interval_seconds)
        except KeyboardInterrupt:
            logger.info('Stopping the alert streams.')
        finally:
            # Each stream closes its client, and so leaves its consumer group, before the process ends.
            stop_alert_stream_threads(alert_stream_threads)
