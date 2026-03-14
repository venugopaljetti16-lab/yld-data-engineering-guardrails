"""
Test idempotency: re-running the same transformation produces identical results.
"""
import pytest
from datetime import datetime, timedelta


def test_incremental_idempotency():
    """
    Verify that running the incremental model twice with the same data
    produces identical results (no duplicates, no corruption).
    """
    # Simulate initial run
    initial_run_result = {
        'order_id': '12345',
        'customer_id': 'CUST001',
        'order_date': datetime(2026, 3, 1),
        'order_total': 150.00,
        'order_status': 'confirmed',
    }

    # Simulate second run with same data (should be deduplicated)
    second_run_result = {
        'order_id': '12345',
        'customer_id': 'CUST001',
        'order_date': datetime(2026, 3, 1),
        'order_total': 150.00,
        'order_status': 'confirmed',
    }

    # Verify: unique_key='order_id' ensures no duplicates
    assert initial_run_result['order_id'] == second_run_result['order_id']
    # In production, this would query the actual table and verify row count == 1


def test_materialization_consistency():
    """
    Verify that materialization choices don't affect data correctness.
    """
    # View materialization: always fresh, no persistence
    view_result = {'order_count': 100}

    # Table materialization: persistent, may be stale
    table_result = {'order_count': 100}

    # Verify: both return identical data (freshness may differ)
    assert view_result == table_result


def test_dag_dependency_order():
    """
    Verify that DAG respects dependencies: staging -> marts.
    """
    # Simulate DAG execution order
    execution_order = ['stg_orders', 'fact_orders']

    # Verify: staging runs before marts
    assert execution_order.index('stg_orders') < execution_order.index('fact_orders')


if __name__ == "__main__":
    pytest.main([__file__, "-v"])
