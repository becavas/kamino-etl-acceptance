"""Pruebas de aceptación de sales/orders: escenarios aprobados sobre bronze.orders."""

import pytest

from .support import OUTPUT, SOURCE, assert_output_matches, scenario, scenarios_of_batch

FIRST_BATCH_SCENARIOS = [
    "orders-nominal",
    "orders-edge-normalization",
    "orders-duplicates",
    "orders-nulls",
    "orders-rejection",
    "orders-temporal-utc",
]


def _inputs(item):
    return item["inputs"][SOURCE["id"]]


def _expected(item):
    return item["expected"][OUTPUT["table"]]


@pytest.mark.parametrize("scenario_id", FIRST_BATCH_SCENARIOS)
def test_first_file_publishes_expected_rows(job, scenario_id):
    """T1-T6 y T10: un archivo con las entradas del escenario publica sus filas esperadas."""
    item = scenario(scenario_id)
    assert item.get("acceptance_batch", 1) == 1
    job.add_file("batch_01.csv", _inputs(item))
    job.run()
    assert_output_matches(job, _expected(item))


def test_second_file_is_incorporated_once(job):
    """T7 y T8: el segundo lote se añade una vez y reejecutar sin archivos no cambia nada."""
    first = scenarios_of_batch(1)
    first_expected = [row for item in first for row in _expected(item)]
    job.add_file("batch_01.csv", [row for item in first for row in _inputs(item)])
    job.run()
    assert_output_matches(job, first_expected)

    second = scenario("orders-second-file")
    assert second.get("acceptance_batch", 1) == 2
    job.add_file("batch_02.csv", _inputs(second))
    job.run()
    assert_output_matches(job, first_expected + _expected(second))

    job.run()
    assert_output_matches(job, first_expected + _expected(second))


def test_later_file_updates_published_order(job):
    """T9: un archivo posterior actualiza por order_id sin duplicar ni retroceder versiones."""
    nominal = scenario("orders-nominal")
    job.add_file("batch_01.csv", _inputs(nominal))
    job.run()
    assert_output_matches(job, _expected(nominal))

    newer = {
        "order_id": " ord-n001",
        "customer_id": "CUS-N001",
        "order_date": "2026-12-01",
        "order_status": "DELIVERED",
        "net_amount_usd": "149.50",
        "updated_at": "2026-12-03T01:00:00+01:00",
    }
    older = {
        "order_id": "ORD-N002",
        "customer_id": "CUS-N002",
        "order_date": "2026-12-02",
        "order_status": "CANCELLED",
        "net_amount_usd": "99.00",
        "updated_at": "2026-12-02T08:14:59Z",
    }
    job.add_file("batch_02.csv", [newer, older])
    job.run()
    updated = {
        "order_id": "ORD-N001",
        "customer_id": "CUS-N001",
        "order_date": "2026-12-01",
        "order_status": "DELIVERED",
        "net_amount_usd": "149.50",
        "updated_at": "2026-12-03T00:00:00Z",
    }
    unchanged = next(row for row in _expected(nominal) if row["order_id"] == "ORD-N002")
    assert_output_matches(job, [updated, unchanged])
