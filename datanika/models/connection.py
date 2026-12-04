import enum
from datetime import datetime

from sqlalchemy import DateTime, Enum, String, Text
from sqlalchemy.orm import Mapped, mapped_column
from sqlalchemy.types import JSON

from datanika.models.base import Base, TenantMixin, TimestampMixin


class ConnectionType(enum.StrEnum):
    POSTGRES = "postgres"
    MYSQL = "mysql"
    MSSQL = "mssql"
    SQLITE = "sqlite"
    REST_API = "rest_api"
    BIGQUERY = "bigquery"
    SNOWFLAKE = "snowflake"
    REDSHIFT = "redshift"
    S3 = "s3"
    CSV = "csv"
    JSON = "json"
    PARQUET = "parquet"
    GOOGLE_SHEETS = "google_sheets"
    MONGODB = "mongodb"
    CLICKHOUSE = "clickhouse"
    DUCKDB = "duckdb"
    DATABRICKS = "databricks"
    SYNAPSE = "synapse"
    ORACLE = "oracle"
    STRIPE = "stripe"
    GITHUB = "github"
    HUBSPOT = "hubspot"
    SALESFORCE = "salesforce"
    SHOPIFY = "shopify"
    JIRA = "jira"
    SLACK = "slack"
    GOOGLE_ANALYTICS = "google_analytics"
    GOOGLE_ADS = "google_ads"
    FACEBOOK_ADS = "facebook_ads"
    ZENDESK = "zendesk"
    AIRTABLE = "airtable"
    NOTION = "notion"
    PIPEDRIVE = "pipedrive"
    FRESHDESK = "freshdesk"
    ASANA = "asana"
    KAFKA = "kafka"
    OPENAPI = "openapi"
    SERVICENOW = "servicenow"
    SHAREPOINT = "sharepoint"


class ConnectionDirection(enum.StrEnum):
    SOURCE = "source"
    DESTINATION = "destination"
    BOTH = "both"


class Connection(Base, TenantMixin, TimestampMixin):
    __tablename__ = "connections"

    id: Mapped[int] = mapped_column(primary_key=True, autoincrement=True)
    name: Mapped[str] = mapped_column(String(255), nullable=False)
    connection_type: Mapped[ConnectionType] = mapped_column(
        Enum(ConnectionType, native_enum=False, length=30), nullable=False
    )
    direction: Mapped[ConnectionDirection] = mapped_column(
        Enum(ConnectionDirection, native_enum=False, length=20), nullable=False
    )
    config_encrypted: Mapped[str] = mapped_column(Text, nullable=False)
    freshness_config: Mapped[dict | None] = mapped_column(JSON, nullable=True, default=None)
    source_template_slug: Mapped[str | None] = mapped_column(
        String(128), nullable=True, default=None
    )
    template_first_run_fired_at: Mapped[datetime | None] = mapped_column(
        DateTime(timezone=True), nullable=True, default=None
    )
