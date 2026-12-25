"""one delivery per event and subscription

Revision ID: 9c2d7e1a5f30
Revises: 4b1b1039bfc7
"""

from alembic import op

revision = "9c2d7e1a5f30"
down_revision = "4b1b1039bfc7"
branch_labels = None
depends_on = None


def upgrade():
    # Older code could store several rows per pair. Keep a successful one if
    # there is one, otherwise the newest.
    op.execute(
        """
        DELETE FROM deliveries WHERE id IN (
            SELECT id FROM (
                SELECT id, ROW_NUMBER() OVER (
                    PARTITION BY event_id, subscription_id
                    ORDER BY CASE WHEN status = 'success' THEN 0 ELSE 1 END, id DESC
                ) AS n FROM deliveries
            ) ranked WHERE n > 1
        )
        """
    )
    op.create_unique_constraint(
        "uq_delivery_event_sub", "deliveries", ["event_id", "subscription_id"]
    )


def downgrade():
    op.drop_constraint("uq_delivery_event_sub", "deliveries", type_="unique")
