"""
Utilities for scanning a DynamoDB table.
"""

from typing import Any, Unpack

from mypy_boto3_dynamodb.service_resource import Table
from mypy_boto3_dynamodb.type_defs import ScanInputTableScanTypeDef


def fetch_all_items(
    table: Table,
    **scan_kwargs: Unpack[ScanInputTableScanTypeDef],
) -> list[dict[str, Any]]:
    """
    Scan a DynamoDB table across all pages and return all matching items.

    :param table: Boto3 DynamoDB Table resource
    :param scan_kwargs: Keyword arguments forwarded to ``table.scan(...)``
    :return: List of all scanned items
    """
    items: list[dict[str, Any]] = []
    scan = table.scan(**scan_kwargs)
    while True:
        items.extend(scan.get("Items", []))

        last_evaluated_key = scan.get("LastEvaluatedKey")
        if not last_evaluated_key:
            break
        print(f"Scanned {len(items)} items - last key: {last_evaluated_key}")
        scan_kwargs["ExclusiveStartKey"] = last_evaluated_key
        scan = table.scan(**scan_kwargs)

    return items
