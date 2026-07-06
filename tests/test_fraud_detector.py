from fraud_detector import FraudDetector


def transaction(transaction_id: str, amount: float = 25.0) -> dict[str, object]:
    return {
        "transaction_id": transaction_id,
        "account_id": "acct_test",
        "amount": amount,
    }


def test_normal_transaction_is_not_fraud() -> None:
    detector = FraudDetector()

    assert detector.detect(transaction("tx-1"), observed_at=0.0) == []


def test_single_high_value_transaction_is_fraud() -> None:
    detector = FraudDetector()

    reasons = detector.detect(transaction("tx-1", amount=10_000.01), observed_at=0.0)

    assert "amount_exceeds_10000" in reasons


def test_four_transactions_within_ten_seconds_are_fraud() -> None:
    detector = FraudDetector()

    for index, observed_at in enumerate((0.0, 2.0, 4.0), start=1):
        assert detector.detect(
            transaction(f"tx-{index}"), observed_at=observed_at
        ) == []

    reasons = detector.detect(transaction("tx-4"), observed_at=6.0)

    assert "more_than_3_transactions_in_10_seconds" in reasons


def test_transactions_outside_ten_second_window_are_not_fraud() -> None:
    detector = FraudDetector()

    for index, observed_at in enumerate((0.0, 11.0, 22.0, 33.0), start=1):
        reasons = detector.detect(
            transaction(f"tx-{index}"), observed_at=observed_at
        )
        assert reasons == []
