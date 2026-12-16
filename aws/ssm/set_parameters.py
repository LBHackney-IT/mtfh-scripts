"""
Script to set an SSM parameter for a list of AWS accounts.
Edit the PARAMETER_VALUES variable to set the path and value for each stage.
"""

from typing_extensions import Literal, TypedDict

from mypy_boto3_ssm.client import SSMClient

from aws.authentication.generate_aws_resource import generate_aws_service
from enums.enums import Stage

ParameterType = Literal["String", "StringList", "SecureString"]


class ParameterValue(TypedDict):
    stage: Stage
    path: str
    type: ParameterType
    value: str


# ==== Configuration ====
# Set the path and value of the parameter for each stage

PREFIX = "<project-name>"
SUFFIX = "<parameter-name>"

PARAMETER_VALUES: list[ParameterValue] = [
    {
        "stage": Stage.HOUSING_DEVELOPMENT,
        "path": f"/{PREFIX}/development/{SUFFIX}",
        "type": "String",
        "value": "<dev_value>",
    },
    {
        "stage": Stage.HOUSING_STAGING,
        "path": f"/{PREFIX}/staging/{SUFFIX}",
        "type": "String",
        "value": "<staging_value>",
    },
    {
        "stage": Stage.HOUSING_PRODUCTION,
        "path": f"/{PREFIX}/production/{SUFFIX}",
        "type": "String",
        "value": "<production_value>",
    },
]
# =======================

def set_parameters(parameter_values: list[ParameterValue]) -> None:
    """Set the SSM parameter for each configured stage"""
    for parameter_value in parameter_values:
        stage = parameter_value["stage"]
        path = parameter_value["path"]
        parameter_type = parameter_value["type"]
        value = parameter_value["value"]
        print(f"\nSetting parameter {path} for stage {stage.value}")
        ssm_client: SSMClient = generate_aws_service("ssm", stage)
        response = ssm_client.put_parameter(
            Name=path,
            Value=value,
            Type=parameter_type,
            Overwrite=True,
        )
        print(f"Set parameter {path} to version {response['Version']}")


def verify_parameters(parameter_values: list[ParameterValue]) -> None:
    """Verify the SSM parameter for each configured stage"""
    for parameter_value in parameter_values:
        stage = parameter_value["stage"]
        path = parameter_value["path"]
        print(f"\nVerifying parameter {path} for stage {stage.value}")
        ssm_client: SSMClient = generate_aws_service("ssm", stage)
        response = ssm_client.get_parameter(Name=path, WithDecryption=True)
        value = response["Parameter"].get("Value")
        if value == parameter_value["value"]:
            print(f"Parameter {path} has the expected value")
        else:
            print(f"Parameter {path} has an unexpected value: {value}")


def main() -> None:
    set_parameters(PARAMETER_VALUES)
    verify_parameters(PARAMETER_VALUES)


if __name__ == "__main__":
    main()
