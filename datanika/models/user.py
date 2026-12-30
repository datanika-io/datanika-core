import enum
from datetime import datetime

from sqlalchemy import BigInteger, Boolean, DateTime, Enum, ForeignKey, String
from sqlalchemy.orm import Mapped, mapped_column, relationship

from datanika.models.base import Base, TimestampMixin


class MemberRole(enum.StrEnum):
    OWNER = "owner"
    ADMIN = "admin"
    EDITOR = "editor"
    VIEWER = "viewer"


class Organization(Base, TimestampMixin):
    __tablename__ = "organizations"

    id: Mapped[int] = mapped_column(primary_key=True, autoincrement=True)
    name: Mapped[str] = mapped_column(String(255), nullable=False)
    slug: Mapped[str] = mapped_column(String(255), nullable=False, unique=True)
    default_dbt_schema: Mapped[str] = mapped_column(String(255), nullable=False, default="datanika")

    memberships: Mapped[list["Membership"]] = relationship(back_populates="organization")


class User(Base, TimestampMixin):
    __tablename__ = "users"

    id: Mapped[int] = mapped_column(primary_key=True, autoincrement=True)

    password_hash: Mapped[str] = mapped_column(String(255), nullable=False)
    is_active: Mapped[bool] = mapped_column(Boolean, default=True, nullable=False)
    email_verified: Mapped[bool] = mapped_column(Boolean, default=False, nullable=False)
    # The provider name ("google"), not the subject. The subject lives on `user_pii`.
    oauth_provider: Mapped[str | None] = mapped_column(String(50), nullable=True)
    # When a human last chose this password (core#623). Two jobs:
    #
    # 1. NULL means "never set a password", which is the discriminator the
    #    Settings card uses to offer "Set a password" instead of a
    #    current-password field it could never satisfy. It must NOT be inferred
    #    from ``oauth_provider``: ``find_or_create_oauth_user`` backfills that
    #    column onto a *pre-existing password account* on first social login, so
    #    gating on it would drop current-password re-verification for people who
    #    do have one.
    # 2. Access and refresh tokens minted before it are refused. Access-token
    #    revalidation and refresh redemption share one helper, so a credential
    #    update ends other sessions on the next check.
    password_changed_at: Mapped[datetime | None] = mapped_column(
        DateTime(timezone=True), nullable=True
    )
    # Written by the account action that ends other sessions, and by a
    # confirmed email update. Access and refresh tokens minted before it are
    # refused the same way as tokens minted before ``password_changed_at``.
    # NULL means this account has never used either of those actions.
    sessions_ended_at: Mapped[datetime | None] = mapped_column(
        DateTime(timezone=True), nullable=True
    )
    onboarding_checklist_dismissed_at: Mapped[datetime | None] = mapped_column(
        DateTime(timezone=True), nullable=True
    )
    # Optional signup attribution for funnel analysis (core#1837). NULL means
    # the person skipped the field. Stored as a closed-set slug, never free text.
    hear_about: Mapped[str | None] = mapped_column(String(32), nullable=True)

    memberships: Mapped[list["Membership"]] = relationship(back_populates="user")


class Membership(Base, TimestampMixin):
    __tablename__ = "memberships"

    id: Mapped[int] = mapped_column(primary_key=True, autoincrement=True)
    user_id: Mapped[int] = mapped_column(BigInteger, ForeignKey("users.id"), nullable=False)
    org_id: Mapped[int] = mapped_column(BigInteger, ForeignKey("organizations.id"), nullable=False)
    role: Mapped[MemberRole] = mapped_column(
        Enum(MemberRole, native_enum=False, length=20), nullable=False
    )

    user: Mapped["User"] = relationship(back_populates="memberships")
    organization: Mapped["Organization"] = relationship(back_populates="memberships")
