"""
Utilities for scanning a DynamoDB table.
"""

from typing import Any, Unpack

from mypy_boto3_dynamodb.service_resource import Table
from mypy_boto3_dynamodb.type_defs import ScanInputTableScanTypeDef
from progress.bar import Bar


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
    with Bar(f"Scanning {table.name}", max=table.item_count) as progress_bar:
        scan = table.scan(**scan_kwargs)
        while True:
            page_items = scan.get("Items", [])
            items.extend(page_items)
            progress_bar.next(scan.get("ScannedCount", len(page_items)))

            last_evaluated_key = scan.get("LastEvaluatedKey")
            if not last_evaluated_key:
                break
            scan_kwargs["ExclusiveStartKey"] = last_evaluated_key
            scan = table.scan(**scan_kwargs)

    return items
