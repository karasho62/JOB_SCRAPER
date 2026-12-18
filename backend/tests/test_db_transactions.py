from types import SimpleNamespace
from unittest.mock import MagicMock

from sqlalchemy.engine import Engine
from sqlalchemy.orm import Session, SessionTransactionOrigin

from app.utils.db_transactions import release_implicit_read


def _build_sqlite_session(*, driver_connection: object) -> MagicMock:
    session = MagicMock(spec=Session)
    session.new = ()
    session.dirty = ()
    session.deleted = ()
    session.in_nested_transaction.return_value = False
    session.get_bind.return_value = MagicMock(spec=Engine)
    session.get_transaction.return_value = SimpleNamespace(
        origin=SessionTransactionOrigin.AUTOBEGIN,
        is_active=True,
    )
    session.connection.return_value = SimpleNamespace(
        dialect=SimpleNamespace(name="sqlite"),
        connection=SimpleNamespace(driver_connection=driver_connection),
    )
    return session


def test_release_implicit_read_sqlite_returns_false_when_driver_connection_is_none() -> None:
    session = _build_sqlite_session(driver_connection=None)

    assert release_implicit_read(session) is False
    session.rollback.assert_not_called()


def test_release_implicit_read_sqlite_returns_false_when_in_transaction() -> None:
    session = _build_sqlite_session(
        driver_connection=SimpleNamespace(in_transaction=True)
    )

    assert release_implicit_read(session) is False
    session.rollback.assert_not_called()


def test_release_implicit_read_sqlite_rolls_back_when_not_in_transaction() -> None:
    session = _build_sqlite_session(
        driver_connection=SimpleNamespace(in_transaction=False)
    )

    assert release_implicit_read(session) is True
    session.rollback.assert_called_once()
