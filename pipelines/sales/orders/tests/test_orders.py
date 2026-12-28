"""Pruebas de aceptación de sales/orders: escenarios aprobados sobre bronze.orders."""

import pytest

from .support import (
    DELIVERED_COLUMNS,
    OUTPUT,
    SOURCE,
    assert_output_matches,
    scenario,
    scenarios_of_batch,
)

FIRST_BATCH_SCENARIOS = [
    "orders-nominal",
    "orders-edge-normalization",
    "orders-duplicates",
    "orders-nulls",
    "orders-rejection",
    "orders-temporal-utc",
]
# update-orders-v3: el lote 1 suma el escenario de TR-06 a los entregados.
STATUS_GROUP_SCENARIOS = [*FIRST_BATCH_SCENARIOS, "orders-status-group"]


def _inputs(item):
    return item["inputs"][SOURCE["id"]]


def _expected(item):
    return item["expected"][OUTPUT["table"]]


def _first_batch():
    first = scenarios_of_batch(1)
    assert [item["id"] for item in first] == STATUS_GROUP_SCENARIOS
    return (
        [row for item in first for row in _inputs(item)],
        [row for item in first for row in _expected(item)],
    )


# Regresión de la versión entregada: mismas entradas y filas, comparadas en las seis columnas
# del contrato entregado.


@pytest.mark.parametrize("scenario_id", FIRST_BATCH_SCENARIOS)
def test_first_file_publishes_expected_rows(job, scenario_id):
    """T1-T6 y T10: un archivo con las entradas del escenario publica sus filas esperadas."""
    item = scenario(scenario_id)
    assert item.get("acceptance_batch", 1) == 1
    job.add_file("batch_01.csv", _inputs(item))
    job.run()
    assert_output_matches(job, _expected(item), DELIVERED_COLUMNS)


def test_second_file_is_incorporated_once(job):
    """T7 y T8: el segundo lote se añade una vez y reejecutar sin archivos no cambia nada."""
    first = scenarios_of_batch(1)
    first_expected = [row for item in first for row in _expected(item)]
    job.add_file("batch_01.csv", [row for item in first for row in _inputs(item)])
    job.run()
    assert_output_matches(job, first_expected, DELIVERED_COLUMNS)

    second = scenario("orders-second-file")
    assert second.get("acceptance_batch", 1) == 2
    job.add_file("batch_02.csv", _inputs(second))
    job.run()
    assert_output_matches(job, first_expected + _expected(second), DELIVERED_COLUMNS)

    job.run()
    assert_output_matches(job, first_expected + _expected(second), DELIVERED_COLUMNS)


def test_later_file_updates_published_order(job):
    """T9: un archivo posterior actualiza por order_id sin duplicar ni retroceder versiones."""
    nominal = scenario("orders-nominal")
    job.add_file("batch_01.csv", _inputs(nominal))
    job.run()
    assert_output_matches(job, _expected(nominal), DELIVERED_COLUMNS)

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
    assert_output_matches(job, [updated, unchanged], DELIVERED_COLUMNS)


# Conducta de update-orders-v3: contrato de siete columnas con order_status_group (TR-06).


@pytest.mark.parametrize("scenario_id", STATUS_GROUP_SCENARIOS)
def test_first_file_publishes_status_group(job, scenario_id):
    """T1, T2, T7 y T8: el escenario publica sus filas con order_status_group y siete columnas."""
    item = scenario(scenario_id)
    assert item.get("acceptance_batch", 1) == 1
    job.add_file("batch_01.csv", _inputs(item))
    job.run()
    assert_output_matches(job, _expected(item))


def test_second_file_is_incorporated_once_with_status_group(job):
    """T3: el segundo lote se añade una vez con order_status_group y reejecutar no cambia nada."""
    first_inputs, first_expected = _first_batch()
    job.add_file("batch_01.csv", first_inputs)
    job.run()
    assert_output_matches(job, first_expected)

    second = scenario("orders-second-file")
    assert second.get("acceptance_batch", 1) == 2
    job.add_file("batch_02.csv", _inputs(second))
    job.run()
    assert_output_matches(job, first_expected + _expected(second))

    job.run()
    assert_output_matches(job, first_expected + _expected(second))


def test_later_file_recalculates_status_group(job):
    """T4: una versión más reciente de un pedido publicado recalcula su order_status_group."""
    nominal = scenario("orders-nominal")
    job.add_file("batch_01.csv", _inputs(nominal))
    job.run()
    assert_output_matches(job, _expected(nominal))

    newer = {
        "order_id": "ord-n002 ",
        "customer_id": "CUS-N002",
        "order_date": "2026-12-02",
        "order_status": "CANCELLED",
        "net_amount_usd": "95.00",
        "updated_at": "2026-12-03T00:30:00+01:00",
    }
    older = {
        "order_id": "ORD-N001",
        "customer_id": "CUS-N001",
        "order_date": "2026-12-01",
        "order_status": "PENDING",
        "net_amount_usd": "151.00",
        "updated_at": "2026-12-01T04:59:59-05:00",
    }
    job.add_file("batch_02.csv", [newer, older])
    job.run()
    updated = {
        "order_id": "ORD-N002",
        "customer_id": "CUS-N002",
        "order_date": "2026-12-02",
        "order_status": "CANCELLED",
        "net_amount_usd": "95.00",
        "updated_at": "2026-12-02T23:30:00Z",
        "order_status_group": "CANCELLED",
    }
    unchanged = next(row for row in _expected(nominal) if row["order_id"] == "ORD-N001")
    assert_output_matches(job, [unchanged, updated])

    job.run()
    assert_output_matches(job, [unchanged, updated])


def test_migration_backfills_published_rows_without_new_files(job, local_not_null):
    """T5 y T7: sin archivos, las filas del contrato entregado reciben order_status_group."""
    _, history = _first_batch()
    job.publish_delivered(history)
    assert_output_matches(job, history, DELIVERED_COLUMNS)

    job.run()
    assert_output_matches(job, history)
    assert "order_status_group" in local_not_null.applied

    job.run()
    assert_output_matches(job, history)


def test_migration_then_new_file_merges_status_group(job, local_not_null):
    """T6 y T7: tras migrar las filas históricas se fusiona un archivo nuevo con su grupo."""
    _, history = _first_batch()
    job.publish_delivered(history)
    assert_output_matches(job, history, DELIVERED_COLUMNS)

    second = scenario("orders-second-file")
    job.add_file("batch_02.csv", _inputs(second))
    job.run()
    assert_output_matches(job, history + _expected(second))
    assert "order_status_group" in local_not_null.applied

    job.run()
    assert_output_matches(job, history + _expected(second))
