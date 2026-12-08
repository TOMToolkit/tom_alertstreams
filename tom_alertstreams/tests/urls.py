"""The URLs of the test settings (boot_django.py): the Django admin, for test_admin.py."""
from django.contrib import admin
from django.urls import path

urlpatterns = [
    path('admin/', admin.site.urls),
]
