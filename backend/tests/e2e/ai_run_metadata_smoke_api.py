"""Large owned PostgreSQL history fixture through production AI read routes."""

from tests.e2e.ai_run_item_smoke_api import create_app as create_item_app


def create_app():
    return create_item_app(size=5000)
