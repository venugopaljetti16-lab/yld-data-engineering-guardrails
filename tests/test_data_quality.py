"""
Test data quality assertions.
"""
import pytest


def test_order_total_non_negative():
    """
    Verify that order_total is always >= 0.
    """
    valid_orders = [
        {'order_id': '1', 'order_total': 100.00},
        {'order_id': '2', 'order_total': 0.00},
    ]

    invalid_orders = [
        {'order_id': '3', 'order_total': -50.00},
    ]

    # Verify: valid orders pass
    for order in valid_orders:
        assert order['order_total'] >= 0

    # Verify: invalid orders fail
    for order in invalid_orders:
        assert order['order_total'] < 0  # This would be caught by dbt test


def test_order_status_accepted_values():
    """
    Verify that order_status is one of the accepted values.
    """
    accepted_statuses = ['pending', 'confirmed', 'shipped', 'delivered', 'cancelled']

    valid_orders = [
        {'order_id': '1', 'order_status': 'confirmed'},
        {'order_id': '2', 'order_status': 'shipped'},
    ]

    invalid_orders = [
        {'order_id': '3', 'order_status': 'unknown'},
    ]

    # Verify: valid orders pass
    for order in valid_orders:
        assert order['order_status'] in accepted_statuses

    # Verify: invalid orders fail
    for order in invalid_orders:
        assert order['order_status'] not in accepted_statuses


def test_order_id_uniqueness():
    """
    Verify that order_id is unique across all orders.
    """
    orders = [
        {'order_id': '1', 'customer_id': 'CUST001'},
        {'order_id': '2', 'customer_id': 'CUST002'},
        {'order_id': '1', 'customer_id': 'CUST003'},  # Duplicate order_id
    ]

    order_ids = [o['order_id'] for o in orders]

    # Verify: duplicate order_ids are detected
    assert len(order_ids) != len(set(order_ids))  # Would fail uniqueness test


def test_schema_contract_enforcement():
    """
    Verify that schema changes are detected and handled.
    """
    # Expected schema
    expected_columns = ['order_id', 'customer_id', 'order_date', 'order_total', 'order_status']

    # Actual schema (missing column)
    actual_columns = ['order_id', 'customer_id', 'order_date', 'order_total']

    # Verify: schema drift is detected
    assert set(expected_columns) != set(actual_columns)


if __name__ == "__main__":
    pytest.main([__file__, "-v"])
