"""Visitor contact-form messages (core#1851).

This table is not tenant-scoped. A visitor is not an organization, so there is
no ``org_id`` and no tenant filter. Delivery status is stored per channel so a
Telegram or email failure does not lose the message.
"""

from datetime import datetime

from sqlalchemy import DateTime, String, Text, func
from sqlalchemy.orm import Mapped, mapped_column

from datanika.models.base import Base


class ContactMessage(Base):
    __tablename__ = "contact_messages"

    id: Mapped[int] = mapped_column(primary_key=True, autoincrement=True)
    name: Mapped[str] = mapped_column(String(200), nullable=False)
    email: Mapped[str] = mapped_column(String(200), nullable=False)
    message: Mapped[str] = mapped_column(Text, nullable=False)
    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), server_default=func.now(), nullable=False
    )
    telegram_status: Mapped[str] = mapped_column(String(16), nullable=False, default="pending")
    email_status: Mapped[str] = mapped_column(String(16), nullable=False, default="pending")
