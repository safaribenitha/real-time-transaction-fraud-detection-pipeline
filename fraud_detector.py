"""Dependency-free fraud rules used by the transaction consumer."""

import time
from collections import defaultdict, deque
from collections.abc import Mapping


HIGH_VALUE_REASON = "amount_exceeds_10000"
VELOCITY_REASON = "more_than_3_transactions_in_10_seconds"


class FraudDetector:
    """Evaluate transaction amount and per-account velocity rules in memory."""

    def __init__(
        self,
        high_value_threshold: float = 10_000.0,
        max_transactions: int = 3,
        window_seconds: float = 10.0,
    ) -> None:
        self.high_value_threshold = high_value_threshold
        self.max_transactions = max_transactions
        self.window_seconds = window_seconds
        self._transactions: dict[str, deque[tuple[float, str]]] = defaultdict(deque)
        self._seen_ids: dict[str, set[str]] = defaultdict(set)
        self._last_cleanup = 0.0

    def detect(
        self,
        transaction: Mapping[str, object],
        observed_at: float | None = None,
    ) -> list[str]:
        """Return rule violation identifiers; an empty list means non-fraudulent."""
        account_id = str(transaction["account_id"])
        transaction_id = str(transaction["transaction_id"])
        amount = float(transaction["amount"])
        received_at = time.monotonic() if observed_at is None else observed_at
        transaction_count = self._add_and_count(
            account_id,
            transaction_id,
            received_at,
        )

        reasons: list[str] = []
        if amount > self.high_value_threshold:
            reasons.append(HIGH_VALUE_REASON)
        if transaction_count > self.max_transactions:
            reasons.append(VELOCITY_REASON)
        return reasons

    def _add_and_count(
        self,
        account_id: str,
        transaction_id: str,
        received_at: float,
    ) -> int:
        cutoff = received_at - self.window_seconds
        account_window = self._transactions[account_id]

        while account_window and account_window[0][0] < cutoff:
            _, expired_id = account_window.popleft()
            self._seen_ids[account_id].discard(expired_id)

        # Kafka can replay a message if the offset commit is interrupted. A
        # replay should not inflate the account's transaction velocity.
        if transaction_id not in self._seen_ids[account_id]:
            account_window.append((received_at, transaction_id))
            self._seen_ids[account_id].add(transaction_id)

        if received_at - self._last_cleanup >= self.window_seconds:
            self._remove_stale_accounts(cutoff)
            self._last_cleanup = received_at

        return len(account_window)

    def _remove_stale_accounts(self, cutoff: float) -> None:
        for account_id, account_window in list(self._transactions.items()):
            while account_window and account_window[0][0] < cutoff:
                _, expired_id = account_window.popleft()
                self._seen_ids[account_id].discard(expired_id)
            if not account_window:
                del self._transactions[account_id]
                del self._seen_ids[account_id]
