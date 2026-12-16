import csv
import json
from collections.abc import Callable, Sequence
from pathlib import Path
from typing import Any, Literal


def csv_to_dict_list(file_path: str, is_tsv: bool = False) -> list[dict]:
    """
    Load a csv file into a list of dicts - one dict per row
    Assumes that the first row of the csv file is a header row
    Tries to decode any json into lists or dicts
    :param file_path: Path to csv file to load
    :param is_tsv: If True, treat file as TSV (tab-separated values) instead of CSV
    :return: list of a dict for each row in the csv file
    """
    result_list = []
    with open(file_path) as file_obj:
        delimiter = "\t" if is_tsv else ","
        reader = csv.DictReader(file_obj, delimiter=delimiter)
        for row in reader:
            result_list.append(dict(row))

    for result in result_list:
        for key in result.keys():
            try:
                result[key] = json.loads(result[key])
            except json.JSONDecodeError:
                pass

    return result_list


def csv_to_array(file_path: str) -> list[str]:
    with open(file_path, "r") as csv_file:
        csv_reader = csv.reader(csv_file)
        data_array = []
        for row in csv_reader:
            data_array.append(row[0])
        return data_array


def dict_list_to_file(
    items: Sequence[dict[str, Any]],
    output_file: Path | str,
    columns: dict[str, Callable[[dict[str, Any]], Any]],
    delimiter: Literal[",", "\t"] = "\t",
) -> None:
    """
    Write extracted columns for a sequence of items to a delimited file.

    :param items: Sequence of item dicts
    :param output_file: Destination CSV/TSV file path
    :param columns: Mapping of column heading to extractor callable taking an item dict
    :param delimiter: Field delimiter (',' for CSV, '\\t' for TSV)
    """
    output_path = Path(output_file)
    output_path.parent.mkdir(parents=True, exist_ok=True)

    with open(output_path, "w", newline="", encoding="utf-8") as outfile:
        writer = csv.writer(outfile, delimiter=delimiter, lineterminator="\n")
        writer.writerow(list(columns.keys()))
        for item in items:
            writer.writerow([extractor(item) for extractor in columns.values()])
