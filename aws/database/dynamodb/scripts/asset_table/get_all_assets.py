"""
A script to retrieve id, assetId, assetType and address details for every asset
in the Assets DynamoDB table and export the results to a TSV file.

The output TSV can be imported into Google Sheets / Excel.
"""

from collections.abc import Callable
import os
from pathlib import Path
from typing import Any

# from boto3.dynamodb.conditions import Attr

from aws.database.dynamodb.utils.dynamodb_data_utils import fetch_all_items
from aws.database.dynamodb.utils.get_dynamodb_table import get_dynamodb_table
from aws.utils.csv_to_dict_list import dict_list_to_file
from enums.enums import Stage

LOG_FILE = "logs/get_all_assets.log"
os.makedirs(os.path.dirname(LOG_FILE), exist_ok=True)


class Config:
    TABLE_NAME = "Assets"
    STAGE = Stage.HOUSING_DEVELOPMENT
    OUTPUT_DIRECTORY = Path(__file__).parent / "output"

    COLUMNS: dict[str, Callable] = {
        "id": lambda item: item.get("id", ""),
        "assetId": lambda item: item.get("assetId", ""),
        "assetType": lambda item: item.get("assetType", ""),
        "addressLine1": lambda item: item.get("assetAddress", {}).get("addressLine1"),
        "addressLine2": lambda item: item.get("assetAddress", {}).get("addressLine2"),
        "uprn": lambda item: item.get("assetAddress", {}).get("uprn"),
    }
    PROJECTION_EXPRESSION = (
        "id, assetId, assetType, assetAddress.addressLine1, "
        "assetAddress.addressLine2, assetAddress.uprn"
    )
    FILTER_EXPRESSION: Any = None


def main() -> None:
    output_file = Config.OUTPUT_DIRECTORY / f"all_assets_{Config.STAGE.value}.tsv"
    asset_table = get_dynamodb_table(Config.TABLE_NAME, Config.STAGE)

    scan_kwargs: dict[str, Any] = {
        "ProjectionExpression": Config.PROJECTION_EXPRESSION,
    }
    if Config.FILTER_EXPRESSION is not None:
        scan_kwargs["FilterExpression"] = Config.FILTER_EXPRESSION

    items = fetch_all_items(asset_table, **scan_kwargs)
    dict_list_to_file(items, output_file, Config.COLUMNS)
    print(f"Wrote {len(items)} assets to {output_file}")


if __name__ == "__main__":
    main()
