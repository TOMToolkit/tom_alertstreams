from __future__ import annotations

from django.apps import AppConfig
from django.utils.module_loading import autodiscover_modules


class TomAlertstreamsConfig(AppConfig):
    default_auto_field = 'django.db.models.BigAutoField'
    name = 'tom_alertstreams'

    def ready(self) -> None:
        """Fill the registry of alert handlers when Django starts.

        A function is added to the registry by the ``@alerthandler`` decorator (see
        ``tom_alertstreams/alert_handler_registry.py``), and a decorator runs only when Python
        imports the module that contains it. Nothing else is certain to import a project's
        handler modules, so this method imports the ``alert_handlers`` module of every installed
        app that has one. The Django admin finds each app's ``admin.py`` in the same way.

        ``tom_alertstreams/alert_handlers.py`` is one of the modules imported here, which is how
        ``log_alert`` gets into the registry.

        Django calls ``ready()`` in every process that sets Django up: the web process and each
        management command, ``readstreams`` among them. All of them therefore have the same
        registry.

        An installed app that has no ``alert_handlers`` module is skipped. An exception raised
        while an ``alert_handlers`` module is being imported is not caught: Django does not
        start, and the traceback names the module that failed.
        """
        autodiscover_modules('alert_handlers')
