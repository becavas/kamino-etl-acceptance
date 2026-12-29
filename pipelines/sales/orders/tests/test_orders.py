"""Pruebas de aceptación de sales/orders: escenarios aprobados sobre bronze.orders."""

import pytest

from .support import (
    DELIVERED_COLUMNS,
    OUTPUT,
    SOURCE,
    V2_COLUMNS,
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
# update-orders-v4: el lote 1 suma el escenario del umbral de TR-07.
HIGH_VALUE_SCENARIOS = [*STATUS_GROUP_SCENARIOS, "orders-high-value"]


def _inputs(item):
    return item["inputs"][SOURCE["id"]]


def _expected(item):
    return item["expected"][OUTPUT["table"]]


def _batch(scenario_ids):
    """Entradas y filas esperadas de esos escenarios del lote 1, en orden."""
    items = [scenario(scenario_id) for scenario_id in scenario_ids]
    assert all(item.get("acceptance_batch", 1) == 1 for item in items)
    return (
        [row for item in items for row in _inputs(item)],
        [row for item in items for row in _expected(item)],
    )


def _first_batch():
    """Todo el lote 1 del contrato vigente."""
    assert [item["id"] for item in scenarios_of_batch(1)] == HIGH_VALUE_SCENARIOS
    return _batch(HIGH_VALUE_SCENARIOS)


# Regresión de la versión entregada: mismas entradas y filas, comparadas en las siete columnas
# del contrato entregado (versión 3).


@pytest.mark.parametrize("scenario_id", FIRST_BATCH_SCENARIOS)
def test_first_file_publishes_expected_rows(job, scenario_id):
    """T1: un archivo con las entradas del escenario publica sus filas esperadas."""
    item = scenario(scenario_id)
    assert item.get("acceptance_batch", 1) == 1
    job.add_file("batch_01.csv", _inputs(item))
    job.run()
    assert_output_matches(job, _expected(item), DELIVERED_COLUMNS)


def test_second_file_is_incorporated_once(job):
    """T3: el segundo lote se añade una vez y reejecutar sin archivos no cambia nada."""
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
    """T4: un archivo posterior actualiza por order_id sin duplicar ni retroceder versiones."""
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
        "order_status_group": "CLOSED",
    }
    unchanged = next(row for row in _expected(nominal) if row["order_id"] == "ORD-N002")
    assert_output_matches(job, [updated, unchanged], DELIVERED_COLUMNS)


@pytest.mark.parametrize("scenario_id", STATUS_GROUP_SCENARIOS)
def test_first_file_publishes_status_group(job, scenario_id):
    """T1: el escenario publica sus filas con order_status_group (TR-06)."""
    item = scenario(scenario_id)
    assert item.get("acceptance_batch", 1) == 1
    job.add_file("batch_01.csv", _inputs(item))
    job.run()
    assert_output_matches(job, _expected(item), DELIVERED_COLUMNS)


def test_second_file_is_incorporated_once_with_status_group(job):
    """T3: el segundo lote se añade una vez con order_status_group y reejecutar no cambia nada."""
    first_inputs, first_expected = _batch(STATUS_GROUP_SCENARIOS)
    job.add_file("batch_01.csv", first_inputs)
    job.run()
    assert_output_matches(job, first_expected, DELIVERED_COLUMNS)

    second = scenario("orders-second-file")
    assert second.get("acceptance_batch", 1) == 2
    job.add_file("batch_02.csv", _inputs(second))
    job.run()
    assert_output_matches(job, first_expected + _expected(second), DELIVERED_COLUMNS)

    job.run()
    assert_output_matches(job, first_expected + _expected(second), DELIVERED_COLUMNS)


def test_later_file_recalculates_status_group(job):
    """T4: una versión más reciente de un pedido publicado recalcula su order_status_group."""
    nominal = scenario("orders-nominal")
    job.add_file("batch_01.csv", _inputs(nominal))
    job.run()
    assert_output_matches(job, _expected(nominal), DELIVERED_COLUMNS)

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
    assert_output_matches(job, [unchanged, updated], DELIVERED_COLUMNS)

    job.run()
    assert_output_matches(job, [unchanged, updated], DELIVERED_COLUMNS)


def test_migration_backfills_published_rows_without_new_files(job, local_not_null):
    """T5 y T7: sin archivos, las filas del contrato de seis columnas reciben order_status_group."""
    _, history = _batch(STATUS_GROUP_SCENARIOS)
    job.publish_delivered(history, V2_COLUMNS)
    assert_output_matches(job, history, V2_COLUMNS)

    job.run()
    assert_output_matches(job, history, DELIVERED_COLUMNS)
    assert "order_status_group" in local_not_null.applied

    job.run()
    assert_output_matches(job, history, DELIVERED_COLUMNS)


def test_migration_then_new_file_merges_status_group(job, local_not_null):
    """T6 y T7: tras migrar las filas históricas se fusiona un archivo nuevo con su grupo."""
    _, history = _batch(STATUS_GROUP_SCENARIOS)
    job.publish_delivered(history, V2_COLUMNS)
    assert_output_matches(job, history, V2_COLUMNS)

    second = scenario("orders-second-file")
    job.add_file("batch_02.csv", _inputs(second))
    job.run()
    assert_output_matches(job, history + _expected(second), DELIVERED_COLUMNS)
    assert "order_status_group" in local_not_null.applied

    job.run()
    assert_output_matches(job, history + _expected(second), DELIVERED_COLUMNS)


# Regresión añadida: el escenario nuevo del umbral ya se deduplica y convierte con la conducta
# vigente (TR-04, QR-02), comparado en las siete columnas entregadas.


def test_high_value_scenario_keeps_delivered_columns(job):
    """T2: con el mismo updated_at gana el importe mayor y "100" se publica como 100.00."""
    item = scenario("orders-high-value")
    assert item.get("acceptance_batch", 1) == 1
    job.add_file("batch_01.csv", _inputs(item))
    job.run()
    assert_output_matches(job, _expected(item), DELIVERED_COLUMNS)


# Conducta de update-orders-v4: contrato de ocho columnas con is_high_value (TR-07).


@pytest.mark.parametrize("scenario_id", HIGH_VALUE_SCENARIOS)
def test_first_file_publishes_high_value(job, scenario_id):
    """T1, T2, T7 y T8: el escenario publica sus filas con is_high_value y ocho columnas."""
    item = scenario(scenario_id)
    assert item.get("acceptance_batch", 1) == 1
    job.add_file("batch_01.csv", _inputs(item))
    job.run()
    assert_output_matches(job, _expected(item))


def test_second_file_is_incorporated_once_with_high_value(job):
    """T3 y T8: el segundo lote se añade una vez con is_high_value y reejecutar no cambia nada."""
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


def test_later_file_recalculates_high_value(job):
    """T4: versiones más recientes que cruzan 100.00 recalculan is_high_value y su grupo."""
    nominal = scenario("orders-nominal")
    job.add_file("batch_01.csv", _inputs(nominal))
    job.run()
    assert_output_matches(job, _expected(nominal))

    rises = {
        "order_id": " ord-n002",
        "customer_id": "CUS-N002",
        "order_date": "2026-12-02",
        "order_status": "CANCELLED",
        "net_amount_usd": "100.00",
        "updated_at": "2026-12-02T23:30:00-05:00",
    }
    falls = {
        "order_id": "ORD-N001",
        "customer_id": "CUS-N001",
        "order_date": "2026-12-01",
        "order_status": "DELIVERED",
        "net_amount_usd": "99.99",
        "updated_at": "2026-12-01T12:00:00+01:00",
    }
    stale = {
        "order_id": "ORD-N001",
        "customer_id": "CUS-N001",
        "order_date": "2026-12-01",
        "order_status": "PENDING",
        "net_amount_usd": "500.00",
        "updated_at": "2026-12-01T09:59:59Z",
    }
    job.add_file("batch_02.csv", [rises, falls, stale])
    job.run()
    expected = [
        {
            "order_id": "ORD-N001",
            "customer_id": "CUS-N001",
            "order_date": "2026-12-01",
            "order_status": "DELIVERED",
            "net_amount_usd": "99.99",
            "updated_at": "2026-12-01T11:00:00Z",
            "order_status_group": "CLOSED",
            "is_high_value": False,
        },
        {
            "order_id": "ORD-N002",
            "customer_id": "CUS-N002",
            "order_date": "2026-12-02",
            "order_status": "CANCELLED",
            "net_amount_usd": "100.00",
            "updated_at": "2026-12-03T04:30:00Z",
            "order_status_group": "CANCELLED",
            "is_high_value": True,
        },
    ]
    assert_output_matches(job, expected)

    job.run()
    assert_output_matches(job, expected)


def test_migration_backfills_high_value_without_new_files(job, local_not_null):
    """T5, T7 y T8: sin archivos, las filas de siete columnas reciben is_high_value NOT NULL."""
    _, history = _first_batch()
    job.publish_delivered(history, DELIVERED_COLUMNS)
    assert_output_matches(job, history, DELIVERED_COLUMNS)

    job.run()
    assert_output_matches(job, history)
    assert "is_high_value" in local_not_null.applied

    job.run()
    assert_output_matches(job, history)


def test_migration_then_new_file_merges_high_value(job, local_not_null):
    """T6, T7 y T8: tras migrar las filas de siete columnas se fusiona un archivo nuevo."""
    _, history = _first_batch()
    job.publish_delivered(history, DELIVERED_COLUMNS)
    assert_output_matches(job, history, DELIVERED_COLUMNS)

    second = scenario("orders-second-file")
    job.add_file("batch_02.csv", _inputs(second))
    job.run()
    assert_output_matches(job, history + _expected(second))
    assert "is_high_value" in local_not_null.applied

    job.run()
    assert_output_matches(job, history + _expected(second))
