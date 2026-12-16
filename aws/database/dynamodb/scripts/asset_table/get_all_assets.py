"""
A script to retrieve id, assetId, assetType and address details for every asset
in the Assets DynamoDB table and export the results to a TSV file.

The output TSV can be imported into Google Sheets / Excel.
"""

import csv
import logging
import os
from pathlib import Path

from mypy_boto3_dynamodb.service_resource import Table

from aws.database.dynamodb.utils.get_dynamodb_table import get_dynamodb_table
from enums.enums import Stage

LOG_FILE = "logs/get_all_assets.log"
os.makedirs(os.path.dirname(LOG_FILE), exist_ok=True)
logging.basicConfig(filename=LOG_FILE, level=logging.INFO, format="%(message)s")
logger = logging.getLogger(__name__)


class Config:
    TABLE_NAME = "Assets"
    STAGE = Stage.HOUSING_PRODUCTION
    OUTPUT_DIRECTORY = Path(__file__).parent / "output"

    # Only fetch the attributes needed, to keep the scan cheap
    PROJECTION_EXPRESSION = (
        "id, assetId, assetType, assetAddress.addressLine1, "
        "assetAddress.addressLine2, assetAddress.uprn"
    )
    HEADINGS = ["id", "assetId", "assetType", "addressLine1", "addressLine2", "uprn"]


def write_assets_to_tsv(asset_table: Table, output_file: Path) -> int:
    """
    Scan the entire asset table and write the projected attributes to a TSV file
    :return: The number of assets written
    """
    output_file.parent.mkdir(parents=True, exist_ok=True)
    asset_count = 0

    with open(output_file, "w", newline="", encoding="utf-8") as file:
        writer = csv.writer(file, delimiter="\t", lineterminator="\n")
        writer.writerow(Config.HEADINGS)

        scan = asset_table.scan(ProjectionExpression=Config.PROJECTION_EXPRESSION)
        while True:
            for item in scan.get("Items", []):
                raw_address = item.get("assetAddress")
                asset_address = raw_address if isinstance(raw_address, dict) else {}
                writer.writerow(
                    [
                        item.get("id", ""),
                        item.get("assetId", ""),
                        item.get("assetType", ""),
                        asset_address.get("addressLine1", ""),
                        asset_address.get("addressLine2", ""),
                        asset_address.get("uprn", ""),
                    ]
                )
                asset_count += 1

            last_evaluated_key = scan.get("LastEvaluatedKey")
            if not last_evaluated_key:
                break
            logger.info(
                f"Scanned {asset_count} assets - last key: {last_evaluated_key}"
            )
            scan = asset_table.scan(
                ProjectionExpression=Config.PROJECTION_EXPRESSION,
                ExclusiveStartKey=last_evaluated_key,
            )

    return asset_count


def main() -> None:
    asset_table = get_dynamodb_table(Config.TABLE_NAME, Config.STAGE)
    output_file = Config.OUTPUT_DIRECTORY / f"all_assets_{Config.STAGE.value}.tsv"

    asset_count = write_assets_to_tsv(asset_table, output_file)
    logger.info(f"Wrote {asset_count} assets to {output_file}")


if __name__ == "__main__":
    main()
