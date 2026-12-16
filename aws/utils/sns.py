"""
Utilities for publishing events to SNS
"""

import json
import uuid
from datetime import datetime, timezone
from decimal import Decimal
from typing import Any, Literal, get_args

from boto3 import Session
from mypy_boto3_ssm.client import SSMClient

from enums.enums import Stage

SOURCE_DOMAIN = "mtfh-scripts"
SOURCE_SYSTEM = "mtfh-scripts"

DEFAULT_USER = {"name": "MTFH Scripts", "email": "mtfh.scripts@hackney.gov.uk"}

# Expand these as needed
TopicType = Literal["asset"]
AssetEventType = Literal["AssetCreatedEvent", "AssetUpdatedEvent"]
EventType = AssetEventType

ASSET_EVENT_TYPES: list[EventType] = list(get_args(AssetEventType))

TOPIC_EVENT_TYPES: dict[TopicType, list[EventType]] = {
    "asset": ASSET_EVENT_TYPES,
}


class HackneySns:

    def __init__(self, session: Session, topic_type: TopicType) -> None:
        self.session = session
        self.stage = Stage(session.profile_name)
        self.topic_type: TopicType = topic_type
        self.ssm_client: SSMClient = session.client("ssm")
        self.sns_client: Any = session.client("sns")

    @staticmethod
    def _json_default(value: Any) -> int | float:
        """DynamoDB numbers are read as Decimal, which json cannot serialise by default"""
        if isinstance(value, Decimal):
            return int(value) if value == value.to_integral_value() else float(value)
        raise TypeError(
            f"Object of type {type(value).__name__} is not JSON serializable"
        )

    @staticmethod
    def create_sns_message(
        event_type: EventType,
        user: dict,
        entity_id: str,
        event_data: dict,
    ) -> dict:
        return {
            "id": entity_id,
            "eventType": event_type,
            "sourceDomain": SOURCE_DOMAIN,
            "sourceSystem": SOURCE_SYSTEM,
            "version": "v1",
            "correlationId": str(uuid.uuid4()),
            "dateTime": datetime.now(timezone.utc).isoformat(),
            "user": user,
            "entityId": entity_id,
            "eventData": event_data,
        }

    def get_sns_topic_arn(self) -> str:
        param_path = f"/sns-topic/{self.stage.to_env_name()}/{self.topic_type}/arn"
        topic_arn = self.ssm_client.get_parameter(Name=param_path)["Parameter"].get(
            "Value"
        )
        assert topic_arn, f"{self.topic_type} SNS Topic ARN not found in SSM"
        return topic_arn

    def _validate_event_type(self, event_type: EventType) -> None:
        valid_event_types = TOPIC_EVENT_TYPES.get(self.topic_type)
        if valid_event_types is not None and event_type not in valid_event_types:
            raise ValueError(
                f"Invalid event type '{event_type}' for topic type '{self.topic_type}'. "
                f"Valid event types: {valid_event_types}"
            )

    def emit_event(
        self,
        event_type: EventType,
        entity_id: str,
        event_data: dict,
        user: dict | None = None,
    ) -> None:
        self._validate_event_type(event_type)
        if user is None:
            user = DEFAULT_USER
        message = self.create_sns_message(event_type, user, entity_id, event_data)
        self.sns_client.publish(
            TopicArn=self.get_sns_topic_arn(),
            Message=json.dumps(
                {"default": json.dumps(message, default=self._json_default)}
            ),
            MessageStructure="json",
            MessageGroupId="fake",
        )
