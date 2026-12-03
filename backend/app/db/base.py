"""SQLAlchemy 2.x declarative base class."""

from sqlalchemy.orm import DeclarativeBase


class Base(DeclarativeBase):
    """Base class for all StreamIQ ORM models."""
