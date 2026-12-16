from __future__ import annotations

from datetime import datetime
from typing import Any

DOCUMENTS_STATUSES = {"none", "pending", "rejected", "verified"}
MEDICAL_BOOK_RANK = {"none": 0, "non_food": 1, "food": 2}


def medical_book_rank(value: str | None) -> int:
    if not value:
        return 0
    return MEDICAL_BOOK_RANK.get(value, 0)


def evaluate_performer_eligibility(
    performer: dict[str, Any] | None,
    shift: dict[str, Any],
    now: datetime | None = None,
) -> dict[str, Any]:
    """Single eligibility function shared by catalog, campaigns and booking."""
    del now  # Reserved for future time-based eligibility rules.
    reasons: list[str] = []
    if performer is None:
        return {"can_book": False, "reasons": ["profile_incomplete"]}

    status = performer.get("status")
    incomplete = (
        status != "active"
        or performer.get("merged_into_performer_id") is not None
        or not performer.get("display_name")
        or not performer.get("engagement_type")
    )
    if incomplete:
        reasons.append("profile_incomplete")

    documents_status = performer.get("documents_status")
    if documents_status == "rejected":
        reasons.append("documents_rejected")
    elif documents_status in {"none", "pending"}:
        reasons.append("documents_pending")

    required_engagement_type = shift.get("required_engagement_type")
    if (
        performer.get("engagement_type_validation_status") != "verified"
        or (
            required_engagement_type is not None
            and performer.get("engagement_type") != required_engagement_type
        )
    ):
        reasons.append("engagement_type_not_verified")

    required_medical_book = shift.get("required_medical_book_status")
    if required_medical_book and required_medical_book != "none":
        if medical_book_rank(performer.get("medical_book_status")) < medical_book_rank(required_medical_book):
            reasons.append("medical_book_missing")

    if performer.get("booking_blocked"):
        reasons.append("rating_blocked")
    else:
        block_reason = performer.get("block_reason")
        inactive = (
            status != "active"
            or performer.get("merged_into_performer_id") is not None
        )
        if inactive or (block_reason and block_reason != "rating_zero"):
            reasons.append("account_blocked")

    return {"can_book": not reasons, "reasons": reasons}
