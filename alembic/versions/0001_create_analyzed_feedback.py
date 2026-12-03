"""create analyzed_feedback table

Revision ID: 0001_initial
Revises:
Create Date: 2026-12-02 23:02:00.000000

"""
from typing import Sequence, Union

from alembic import op
import sqlalchemy as sa
from sqlalchemy.dialects import postgresql

revision: str = "0001_initial"
down_revision: Union[str, None] = None
branch_labels: Union[str, Sequence[str], None] = None
depends_on: Union[str, Sequence[str], None] = None


def upgrade() -> None:
    op.create_table(
        "analyzed_feedback",
        sa.Column("event_id", sa.String(length=128), nullable=False),
        sa.Column("customer_id", sa.String(length=128), nullable=False),
        sa.Column("feedback", sa.Text(), nullable=False),
        sa.Column("source", sa.String(length=32), nullable=False),
        sa.Column("event_timestamp", sa.DateTime(timezone=True), nullable=False),
        sa.Column("sentiment", sa.String(length=16), nullable=False),
        sa.Column("category", sa.String(length=32), nullable=False),
        sa.Column("priority", sa.String(length=16), nullable=False),
        sa.Column("emotion", sa.String(length=32), nullable=False),
        sa.Column("summary", sa.String(length=500), nullable=False),
        sa.Column("recommended_action", sa.String(length=500), nullable=False),
        sa.Column("department", sa.String(length=32), nullable=False),
        sa.Column("requires_escalation", sa.Boolean(), nullable=False),
        sa.Column(
            "keywords",
            postgresql.JSONB(astext_type=sa.Text()),
            nullable=False,
        ),
        sa.Column("model_name", sa.String(length=128), nullable=False),
        sa.Column("processing_latency_ms", sa.Float(), nullable=False),
        sa.Column("input_tokens", sa.Integer(), nullable=True),
        sa.Column("output_tokens", sa.Integer(), nullable=True),
        sa.Column("total_tokens", sa.Integer(), nullable=True),
        sa.Column("prompt_version", sa.String(length=32), nullable=False),
        sa.Column("schema_version", sa.String(length=16), nullable=False),
        sa.Column("analyzed_at", sa.DateTime(timezone=True), nullable=False),
        sa.Column(
            "created_at",
            sa.DateTime(timezone=True),
            server_default=sa.text("now()"),
            nullable=False,
        ),
        sa.Column("kafka_topic", sa.String(length=128), nullable=False),
        sa.Column("kafka_partition", sa.Integer(), nullable=False),
        sa.Column("kafka_offset", sa.BigInteger(), nullable=False),
        sa.CheckConstraint("processing_latency_ms >= 0", name="ck_af_latency_nonneg"),
        sa.CheckConstraint("kafka_partition >= 0", name="ck_af_partition_nonneg"),
        sa.CheckConstraint("kafka_offset >= 0", name="ck_af_offset_nonneg"),
        sa.PrimaryKeyConstraint("event_id"),
    )
    op.create_index(
        "ix_analyzed_feedback_event_timestamp",
        "analyzed_feedback",
        ["event_timestamp"],
        unique=False,
    )
    op.create_index(
        "ix_analyzed_feedback_customer_ts",
        "analyzed_feedback",
        ["customer_id", "event_timestamp"],
        unique=False,
    )
    op.create_index(
        "ix_analyzed_feedback_sentiment",
        "analyzed_feedback",
        ["sentiment"],
        unique=False,
    )
    op.create_index(
        "ix_analyzed_feedback_category",
        "analyzed_feedback",
        ["category"],
        unique=False,
    )
    op.create_index(
        "ix_analyzed_feedback_priority",
        "analyzed_feedback",
        ["priority"],
        unique=False,
    )
    op.create_index(
        "ix_analyzed_feedback_escalation_ts",
        "analyzed_feedback",
        ["requires_escalation", "event_timestamp"],
        unique=False,
    )


def downgrade() -> None:
    op.drop_index("ix_analyzed_feedback_escalation_ts", table_name="analyzed_feedback")
    op.drop_index("ix_analyzed_feedback_priority", table_name="analyzed_feedback")
    op.drop_index("ix_analyzed_feedback_category", table_name="analyzed_feedback")
    op.drop_index("ix_analyzed_feedback_sentiment", table_name="analyzed_feedback")
    op.drop_index("ix_analyzed_feedback_customer_ts", table_name="analyzed_feedback")
    op.drop_index("ix_analyzed_feedback_event_timestamp", table_name="analyzed_feedback")
    op.drop_table("analyzed_feedback")
