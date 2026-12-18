"""Transaction boundaries for operations which wait on external services."""

import logging
from collections.abc import Callable, Hashable

from sqlalchemy import event, text
from sqlalchemy.engine import Engine
from sqlalchemy.orm import Session, SessionTransaction, SessionTransactionOrigin

logger = logging.getLogger(__name__)
_ACTIONS = "enrichment_commit_actions"
_COMMITTED = "enrichment_commit_ready"
_INSTALLED = "enrichment_commit_listeners"


def release_implicit_read(db: Session) -> bool:
    """Return whether the session is free to start a new, independently owned unit.

    Never end an explicit transaction, a caller-owned connection or a transaction
    with writes. Rollback expires ORM instances, so capture plain values first.
    """
    if not isinstance(db, Session) or db.new or db.dirty or db.deleted or db.in_nested_transaction():
        return False
    if not isinstance(db.get_bind(), Engine):
        return False
    transaction = db.get_transaction()
    if transaction is None:
        return True
    if transaction.origin != SessionTransactionOrigin.AUTOBEGIN or not transaction.is_active:
        return False
    connection = db.connection()
    if connection.dialect.name == "postgresql":
        # Flushed writes no longer appear in Session.dirty, but assign an XID.
        if connection.scalar(text("SELECT txid_current_if_assigned()")) is not None:
            return False
    elif connection.dialect.name == "sqlite":
        driver_connection = connection.connection.driver_connection
        if driver_connection is None or driver_connection.in_transaction:
            return False
    else:
        return False
    db.rollback()
    return True


def _mark_committed(db: Session) -> None:
    db.info[_COMMITTED] = db.get_nested_transaction() or db.get_transaction()


def _finish_actions(db: Session, transaction: SessionTransaction) -> None:
    # after_commit also runs for savepoints and still holds the connection.
    committed = db.info.get(_COMMITTED) is transaction
    if committed:
        db.info.pop(_COMMITTED, None)
    transactions = db.info.get(_ACTIONS, {})
    actions = transactions.pop(transaction, {})
    if not committed or not actions:
        return
    if transaction.parent is not None:
        transactions.setdefault(transaction.parent, {}).update(actions)
        return
    for key, action in actions.items():
        try:
            action()
        except Exception:
            # The commit is durable. Do not imply it can still be rolled back.
            logger.exception("Post-commit enrichment operation failed for %s", key)


def after_commit_once(db: Session, key: Hashable, action: Callable[[], object]) -> None:
    """Run a deduplicated action after the outer commit releases its connection.

    Actions must use plain captured values and open their own session if needed.
    A rollback or close discards the owning transaction's actions.
    """
    if not db.info.get(_INSTALLED):
        event.listen(db, "after_commit", _mark_committed)
        event.listen(db, "after_transaction_end", _finish_actions)
        db.info[_INSTALLED] = True
    transaction = db.get_nested_transaction() or db.get_transaction() or db.begin()
    db.info.setdefault(_ACTIONS, {}).setdefault(transaction, {})[key] = action
