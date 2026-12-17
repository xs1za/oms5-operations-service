from datetime import date, datetime, time, timedelta, timezone
from decimal import Decimal, InvalidOperation, ROUND_HALF_UP
from enum import StrEnum
from hashlib import sha256
import base64
import binascii
import hmac
import json
import logging
import os
from secrets import token_urlsafe
from secrets import compare_digest
from threading import Event, Thread
from time import monotonic
from typing import Any
from uuid import UUID, uuid4

from fastapi import Body, Depends, FastAPI, Header, HTTPException, Query, Request, Response, status
from fastapi.exception_handlers import (
    http_exception_handler as default_http_exception_handler,
    request_validation_exception_handler as default_request_validation_exception_handler,
)
from fastapi.exceptions import RequestValidationError
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import JSONResponse
from prometheus_client import CONTENT_TYPE_LATEST, generate_latest
from psycopg.errors import UniqueViolation
from pydantic import BaseModel, ConfigDict, Field, field_serializer, field_validator
from starlette.exceptions import HTTPException as StarletteHTTPException

from app import metrics
from app.auth import (
    OPS_ROLES,
    principal_person_id,
    require_internal_token,
    require_oms4_delivery_token,
    require_operator,
    require_performer,
    require_principal,
    require_service_token,
)
from app.eligibility import DOCUMENTS_STATUSES, evaluate_performer_eligibility
from app import outbox as outbox_module
from app.crypto import validate_offer_url_encryption_key
from app.funnel_outbox import funnel_outbox_enabled, run_funnel_outbox
from app.healthcheck.router import router as healthcheck_router
from app.kafka import publish_event
from app.offer_sweep import run_offer_sweep
from app.person_consumer import run_person_consumer
from app.rating_projection_consumer import run_rating_projection_consumer
from app.settings import settings
from app.storage import (
    ActiveRateCardExistsError,
    BookingError,
    RateCardArchivedError,
    RateCardNotFoundError,
    storage,
)


app = FastAPI(title="OMS5 Operations Service", version="0.2.0", root_path=settings.root_path)
app.add_middleware(
    CORSMiddleware,
    allow_origins=["http://localhost:8088", "http://127.0.0.1:8088"],
    allow_credentials=True,
    allow_methods=["*"],
    allow_headers=["*"],
)
app.include_router(healthcheck_router)
logger = logging.getLogger(settings.service_name)


def _catalog_path_kind(request: Request) -> str | None:
    path = request.url.path.rstrip("/")
    if path.endswith("/shifts/available"):
        return "list"
    parts = path.split("/")
    if request.method == "GET" and len(parts) >= 2 and parts[-2] == "shifts" and parts[-1] != "available":
        return "detail"
    return None


def _booking_history_path_request(request: Request) -> bool:
    if request.method != "GET":
        return False
    path = request.url.path.rstrip("/")
    parts = path.split("/")
    if path.endswith("/bookings"):
        return True
    return len(parts) >= 3 and parts[-2] == "bookings" and parts[-1] not in {"cancel"}


def _booking_history_error_result(exc: StarletteHTTPException) -> str:
    detail = exc.detail
    if isinstance(detail, dict) and isinstance(detail.get("code"), str):
        code = detail["code"]
        if code in {"validation_error", "invalid_period", "invalid_cursor", "booking_not_found"}:
            return code
    if exc.status_code == 404:
        return "booking_not_found"
    if exc.status_code == 401:
        return "unauthorized"
    if exc.status_code == 403:
        return "forbidden"
    if exc.status_code == 422:
        return "validation_error"
    return str(exc.status_code)


@app.exception_handler(RequestValidationError)
async def request_validation_exception_handler(request: Request, exc: RequestValidationError) -> Response:
    if request.url.path.rstrip("/").endswith("/operations/settings"):
        return JSONResponse(
            status_code=status.HTTP_422_UNPROCESSABLE_ENTITY,
            content={
                "detail": {
                    "code": "invalid_setting",
                    "message": "cancellation_deadline_hours must be an integer from 1 to 720",
                }
            },
        )
    if _catalog_path_kind(request) is not None:
        metrics.record_catalog_request("validation_error")
    if _booking_history_path_request(request):
        metrics.record_booking_history_request("validation_error")
        return JSONResponse(
            status_code=status.HTTP_422_UNPROCESSABLE_ENTITY,
            content={
                "detail": {
                    "code": "validation_error",
                    "message": "Invalid booking history query parameters",
                }
            },
        )
    return await default_request_validation_exception_handler(request, exc)


@app.exception_handler(StarletteHTTPException)
async def http_exception_handler(request: Request, exc: StarletteHTTPException) -> Response:
    if _catalog_path_kind(request) is not None:
        if exc.status_code == 404:
            result = "not_found"
        elif exc.status_code == 401:
            result = "unauthorized"
        elif exc.status_code == 403:
            result = "forbidden"
        elif exc.status_code == 422:
            result = "validation_error"
        else:
            result = str(exc.status_code)
        metrics.record_catalog_request(result)
    if _booking_history_path_request(request):
        metrics.record_booking_history_request(_booking_history_error_result(exc))
    return await default_http_exception_handler(request, exc)


class ShiftStatus(StrEnum):
    DRAFT = "A00_DRAFT"
    CONFIRM = "A10_CONFIRM"
    SOURCING = "A20_SOURCING"
    CHOICE = "A30_CHOICE"
    EXECUTION = "A40_EXECUTION"
    VERIFY = "A50_VERIFY"
    SETTLE = "A60_SETTLE"
    DOCS_CONFIRM = "A70_CONFIRM"
    CLOSED = "A80_CLOSED"
    ARCHIVE = "A90_ARCHIVE"


class CloseReason(StrEnum):
    PAID = "paid"
    CANCELED = "canceled"
    FAILED = "failed"
    DELETED = "deleted"


class FailureReason(StrEnum):
    ABSENCE = "absence"
    NO_PERFORMER_FOUND = "no_performer_found"
    CLIENT_REJECTED = "client_rejected"
    TIMESHEET_INVALID = "timesheet_invalid"
    MANUAL_ADMIN_DECISION = "manual_admin_decision"
    CLIENT_TIMESHEET_MISSING = "client_timesheet_missing"


class OfferStatus(StrEnum):
    DRAFT = "draft"
    SENT = "sent"
    VIEWED = "viewed"
    ACCEPTED = "accepted"
    DECLINED = "declined"
    WON = "won"
    LOST = "lost"
    EXPIRED = "expired"
    CANCELLED = "cancelled"


class CampaignStatus(StrEnum):
    DRAFT = "draft"
    SENT = "sent"
    CLOSED = "closed"
    CANCELLED = "cancelled"


ALLOWED_TRANSITIONS = {
    ShiftStatus.DRAFT: {ShiftStatus.CONFIRM},
    ShiftStatus.CONFIRM: {ShiftStatus.SOURCING},
    ShiftStatus.SOURCING: {ShiftStatus.CHOICE, ShiftStatus.CLOSED},
    ShiftStatus.CHOICE: {ShiftStatus.SOURCING, ShiftStatus.EXECUTION, ShiftStatus.CLOSED},
    ShiftStatus.EXECUTION: {ShiftStatus.VERIFY},
    ShiftStatus.VERIFY: {ShiftStatus.SETTLE, ShiftStatus.CLOSED},
    ShiftStatus.SETTLE: {ShiftStatus.DOCS_CONFIRM},
    ShiftStatus.DOCS_CONFIRM: {ShiftStatus.CLOSED},
    ShiftStatus.CLOSED: {ShiftStatus.ARCHIVE},
    ShiftStatus.ARCHIVE: set(),
}

ENGAGEMENT_TYPES = {"gph", "self_employed"}
ENGAGEMENT_VALIDATION_STATUSES = {"pending", "verified", "rejected"}
MEDICAL_BOOK_STATUSES = {"none", "non_food", "food"}
RATE_CARD_STATUSES = {"draft", "active", "archived"}
PAY_UNITS = {"shift", "hour"}
CATALOG_MAX_RANGE = timedelta(days=31)
CATALOG_DEFAULT_RANGE = timedelta(days=14)
CATALOG_DEFAULT_TIMEZONE = "Europe/Moscow"
SHIFT_EDITABLE_STATUSES = {ShiftStatus.DRAFT, ShiftStatus.CONFIRM, ShiftStatus.SOURCING}
SHIFT_OWNER_DETAIL_STATUSES = {
    ShiftStatus.CHOICE,
    ShiftStatus.EXECUTION,
    ShiftStatus.VERIFY,
    ShiftStatus.SETTLE,
    ShiftStatus.DOCS_CONFIRM,
    ShiftStatus.CLOSED,
    ShiftStatus.ARCHIVE,
}
MONEY_QUANTUM = Decimal("0.01")
FUNNEL_STAGES = {
    "PERFORMER_BLANK",
    "PERFORMER_PROFILE",
    "PERFORMER_DOCS_PENDING",
    "PERFORMER_READY_NON_MEDICAL",
    "PERFORMER_READY_NON_FOOD",
    "PERFORMER_READY_FOOD",
    "PERFORMER_BOOKED_SHIFT",
    "PERFORMER_FIRST_SHIFT_COMPLETED",
    "PERFORMER_FIFTH_SHIFT_COMPLETED",
    "PERFORMER_PROFILE_DELETED",
}
READY_FUNNEL_STAGES = {
    "PERFORMER_READY_NON_MEDICAL",
    "PERFORMER_READY_NON_FOOD",
    "PERFORMER_READY_FOOD",
    "PERFORMER_BOOKED_SHIFT",
    "PERFORMER_FIRST_SHIFT_COMPLETED",
    "PERFORMER_FIFTH_SHIFT_COMPLETED",
}
PUBLIC_OFFER_HIDDEN_FIELDS = {
    "token_hash",
    "responded_at",
    "delivery_url_encrypted",
    "notification_requested_at",
    "version",
}
PUBLIC_PERFORMER_HIDDEN_FIELDS = {
    "engagement_type_validation_status",
    "funnel_stage",
    "completed_shifts_count",
    "first_booked_at",
    "first_shift_completed_at",
    "fifth_shift_completed_at",
    "source_version",
    "synced_at",
    "merged_into_performer_id",
}


class ClientCreate(BaseModel):
    name: str
    external_id: str | None = None
    client_type_code: str = "head"
    parent_client_id: str | None = None
    address: str | None = None
    city: str | None = Field(default=None, max_length=255)
    country_code: str | None = None
    timezone: str | None = None
    lon: float | None = None
    lat: float | None = None

    @field_validator("client_type_code")
    @classmethod
    def validate_client_type(cls, value: str) -> str:
        if value not in {"head", "division", "object"}:
            raise ValueError("client_type_code must be head, division or object")
        return value

    @field_validator("country_code")
    @classmethod
    def validate_country_code(cls, value: str | None) -> str | None:
        if value is None:
            return None
        normalized = value.strip().upper()
        if len(normalized) != 2:
            raise ValueError("country_code must be a two-letter code")
        return normalized

    @field_validator("lon")
    @classmethod
    def validate_longitude(cls, value: float | None) -> float | None:
        if value is None:
            return None
        if not -180 <= value <= 180:
            raise ValueError("longitude is out of range")
        return value

    @field_validator("lat")
    @classmethod
    def validate_latitude(cls, value: float | None) -> float | None:
        if value is None:
            return None
        if not -90 <= value <= 90:
            raise ValueError("latitude is out of range")
        return value


class PerformerSync(BaseModel):
    person_id: str
    display_name: str = Field(min_length=1, max_length=255)
    email: str | None = None
    phone: str | None = None
    status: str = "active"
    source_version: int = Field(ge=1)
    engagement_type: str | None = None
    engagement_type_validation_status: str | None = None
    funnel_stage: str | None = None
    medical_book_status: str | None = None
    completed_shifts_count: int = Field(default=0, ge=0)
    first_booked_at: datetime | None = None
    first_shift_completed_at: datetime | None = None
    fifth_shift_completed_at: datetime | None = None
    rating: Decimal | None = Field(default=None, ge=0, le=5)
    booking_blocked: bool | None = None
    block_reason: str | None = Field(default=None, max_length=64)
    documents_status: str | None = None

    @field_validator("person_id", mode="before")
    @classmethod
    def normalize_identifier(cls, value):
        if value is None:
            raise ValueError("person_id is required")
        if isinstance(value, float) or isinstance(value, bool):
            raise ValueError("identifier must be a decimal string")
        if isinstance(value, int):
            return str(value)
        return str(value)

    @field_validator("status")
    @classmethod
    def validate_status(cls, value: str) -> str:
        if value not in {"active", "inactive"}:
            raise ValueError("status must be active or inactive")
        return value

    @field_validator("engagement_type")
    @classmethod
    def validate_engagement_type(cls, value: str | None) -> str | None:
        if value is not None and value not in ENGAGEMENT_TYPES:
            raise ValueError("engagement_type must be gph or self_employed")
        return value

    @field_validator("engagement_type_validation_status")
    @classmethod
    def validate_engagement_validation_status(cls, value: str | None) -> str | None:
        if value is not None and value not in ENGAGEMENT_VALIDATION_STATUSES:
            raise ValueError("engagement_type_validation_status must be pending, verified or rejected")
        return value

    @field_validator("funnel_stage")
    @classmethod
    def validate_funnel_stage(cls, value: str | None) -> str | None:
        if value is not None and value not in FUNNEL_STAGES:
            raise ValueError("funnel_stage is unknown")
        return value

    @field_validator("medical_book_status")
    @classmethod
    def validate_medical_book_status(cls, value: str | None) -> str | None:
        if value is not None and value not in MEDICAL_BOOK_STATUSES:
            raise ValueError("medical_book_status must be none, non_food or food")
        return value

    @field_validator("documents_status")
    @classmethod
    def validate_documents_status(cls, value: str | None) -> str | None:
        if value is not None and value not in DOCUMENTS_STATUSES:
            raise ValueError("documents_status must be none, pending, rejected or verified")
        return value


def resolve_performer_person_id(payload: PerformerSync) -> int:
    try:
        person_id = int(payload.person_id)
    except (TypeError, ValueError):
        raise HTTPException(
            status_code=status.HTTP_422_UNPROCESSABLE_ENTITY,
            detail={"code": "validation_error", "message": "person_id must be a decimal BIGINT string"},
        ) from None
    if person_id <= 0:
        raise HTTPException(
            status_code=status.HTTP_422_UNPROCESSABLE_ENTITY,
            detail={"code": "validation_error", "message": "person_id must be positive"},
        )
    return person_id

class ShiftCreate(BaseModel):
    model_config = ConfigDict(extra="forbid")

    client_id: str
    starts_at: datetime
    ends_at: datetime
    location: str | None = Field(default=None, max_length=255)
    required_performers_count: int = Field(default=1, ge=1, le=1)
    publish_at: datetime | None = None
    required_engagement_type: str | None = None
    required_medical_book_status: str | None = None
    pay_rate: Any = None
    pay_currency: str | None = None
    pay_unit: str | None = None
    rate_line_id: str | None = None
    description: str | None = None
    on_site_contact: str | None = None

    @field_validator("ends_at")
    @classmethod
    def validate_interval(cls, value: datetime, info) -> datetime:
        starts_at = info.data.get("starts_at")
        if starts_at and value <= starts_at:
            raise ValueError("ends_at must be greater than starts_at")
        return value


class ShiftUpdate(BaseModel):
    model_config = ConfigDict(extra="forbid")

    starts_at: datetime | None = None
    ends_at: datetime | None = None
    publish_at: datetime | None = None
    required_engagement_type: str | None = None
    required_medical_book_status: str | None = None
    pay_rate: Any = None
    pay_currency: str | None = None
    pay_unit: str | None = None
    rate_line_id: str | None = None
    description: str | None = None
    on_site_contact: str | None = None


class ShiftTransition(BaseModel):
    model_config = ConfigDict(extra="forbid")

    new_status: ShiftStatus
    reason: str | None = None
    close_reason: CloseReason | None = None
    failure_reason: FailureReason | None = None
    publish_at: datetime | None = None


class RateCardCreate(BaseModel):
    model_config = ConfigDict(extra="forbid")

    client_id: str
    name: str = Field(min_length=1, max_length=120)
    valid_from: date
    valid_to: date | None = None


class RateCardUpdate(BaseModel):
    model_config = ConfigDict(extra="forbid")

    name: str | None = Field(default=None, min_length=1, max_length=120)
    valid_from: date | None = None
    valid_to: date | None = None
    status: str | None = None


class RateLineUpsert(BaseModel):
    model_config = ConfigDict(extra="forbid")

    engagement_type: str
    pay_unit: str = "shift"
    pay_rate: Any = None


class OfferCampaignCreate(BaseModel):
    model_config = ConfigDict(extra="forbid")

    performer_ids: list[str] = Field(min_length=1)

    @field_validator("performer_ids")
    @classmethod
    def validate_unique(cls, value: list[str]) -> list[str]:
        if len(set(value)) != len(value):
            raise ValueError("performer_ids must not contain duplicates")
        return value


class BookingCreate(BaseModel):
    model_config = ConfigDict(extra="forbid")

    comment: str | None = Field(default=None, max_length=500)


class BookingCancelRequest(BaseModel):
    model_config = ConfigDict(extra="forbid")

    reason_code: str
    comment: str | None = Field(default=None, max_length=500)

    @field_validator("reason_code")
    @classmethod
    def validate_reason_code(cls, value: str) -> str:
        if value not in {"schedule_conflict", "illness", "transport", "family_reasons", "other"}:
            raise ValueError("reason_code must be schedule_conflict, illness, transport, family_reasons or other")
        return value


class AbsenceDecisionRequest(BaseModel):
    model_config = ConfigDict(extra="forbid")

    decision: str
    comment: str | None = Field(default=None, max_length=500)

    @field_validator("decision")
    @classmethod
    def validate_decision(cls, value: str) -> str:
        if value not in {"confirmed", "rejected"}:
            raise ValueError("decision must be confirmed or rejected")
        return value


class OutcomeCorrectionRequest(BaseModel):
    model_config = ConfigDict(extra="forbid")

    close_reason: str
    failure_reason: str | None = None
    reason: str = Field(min_length=1, max_length=500)


class InternalShiftRead(BaseModel):
    id: str
    client_id: str
    starts_at: datetime
    ends_at: datetime
    status: str
    location: str | None = None
    assigned_performer_id: str | None = None
    assigned_person_id: str | None = None
    assigned_display_name: str | None = None
    close_reason: str | None = None
    failure_reason: str | None = None
    payable_id: str | None = None
    payable_amount: str | None = None
    payable_currency: str | None = None
    payable_status: str | None = None
    payable_reason: str | None = None
    created_at: datetime
    updated_at: datetime

    @field_serializer("starts_at", "ends_at", "created_at", "updated_at")
    def serialize_datetime(self, value: datetime) -> str:
        return utc_iso(as_aware(value))


class TimesheetCreate(BaseModel):
    performer_id: str
    shift_id: str
    work_date: date
    hours: float = Field(gt=0, le=24)


_worker_stop_event: Event | None = None
_worker_threads: list[Thread] = []


@app.get("/metrics", include_in_schema=False)
def metrics_endpoint() -> Response:
    return Response(content=generate_latest(metrics.METRICS_REGISTRY), media_type=CONTENT_TYPE_LATEST)


@app.on_event("startup")
def initialize_database() -> None:
    global _worker_stop_event
    validate_offer_url_encryption_key()
    storage.migrate()
    _worker_stop_event = Event()
    _worker_threads.clear()
    if os.environ.get("ENABLE_PERSON_CONSUMER", "true").lower() not in {"0", "false", "no"}:
        thread = Thread(target=run_person_consumer, kwargs={"stop_event": _worker_stop_event}, daemon=False)
        thread.start()
        _worker_threads.append(thread)
    if os.environ.get("ENABLE_RATING_CONSUMER", "true").lower() not in {"0", "false", "no"}:
        thread = Thread(target=run_rating_projection_consumer, kwargs={"stop_event": _worker_stop_event}, daemon=False)
        thread.start()
        _worker_threads.append(thread)
    if os.environ.get("ENABLE_OFFER_SWEEP", "true").lower() not in {"0", "false", "no"}:
        thread = Thread(target=run_offer_sweep, kwargs={"stop_event": _worker_stop_event}, daemon=False)
        thread.start()
        _worker_threads.append(thread)
    if funnel_outbox_enabled():
        thread = Thread(target=run_funnel_outbox, kwargs={"stop_event": _worker_stop_event}, daemon=False)
        thread.start()
        _worker_threads.append(thread)


@app.on_event("shutdown")
def shutdown_workers() -> None:
    if _worker_stop_event is not None:
        _worker_stop_event.set()
    for thread in list(_worker_threads):
        thread.join(timeout=15.0)
    _worker_threads.clear()


def utcnow() -> datetime:
    return datetime.now(timezone.utc)


def utc_iso(value: datetime) -> str:
    return value.astimezone(timezone.utc).isoformat().replace("+00:00", "Z")


def as_aware(value: datetime) -> datetime:
    return value if value.tzinfo else value.replace(tzinfo=timezone.utc)


def _person_id_str(value: int | None) -> str | None:
    return str(value) if value is not None else None


def _money_string(value: Decimal | str | int | float | None) -> str | None:
    if value is None:
        return None
    decimal_value = Decimal(str(value)).quantize(MONEY_QUANTUM, rounding=ROUND_HALF_UP)
    return format(decimal_value, "f")


def _serialize_shift_author(item: dict) -> dict:
    result = dict(item)
    result["created_by_person_id"] = _person_id_str(result.get("created_by_person_id"))
    result["assigned_performer_person_id"] = _person_id_str(result.get("assigned_performer_person_id"))
    if result.get("pay_rate") is not None:
        result["pay_rate"] = _money_string(result["pay_rate"])
    if result.get("rate_line_id") is not None:
        result["rate_line_id"] = str(result["rate_line_id"])
    return result


def _serialize_history(item: dict) -> dict:
    result = dict(item)
    result["actor_person_id"] = _person_id_str(result.get("actor_person_id"))
    return result


def _serialize_campaign(campaign: dict) -> dict:
    result = dict(campaign)
    result["created_by_person_id"] = _person_id_str(result.get("created_by_person_id"))
    result["created_at"] = utc_iso(as_aware(result["created_at"]))
    return result


def _offer_response(offer: dict, token: str) -> dict:
    return {
        "id": offer["id"],
        "campaign_id": offer["campaign_id"],
        "shift_id": offer["shift_id"],
        "performer_id": offer["performer_id"],
        "status": offer["status"],
        "expires_at": utc_iso(as_aware(offer["expires_at"])),
        "sent_at": utc_iso(as_aware(offer["sent_at"])),
        "public_url": public_offer_url(token),
        "token": token,
    }


def _performer_response(item: dict) -> dict:
    rating = item.get("rating")
    return {
        "id": item["id"],
        "person_id": _person_id_str(item.get("person_id")),
        "display_name": item["display_name"],
        "email": item.get("email"),
        "phone": item.get("phone"),
        "status": item.get("status"),
        "source_version": item.get("source_version"),
        "synced_at": utc_iso(as_aware(item["synced_at"])),
        "engagement_type": item.get("engagement_type"),
        "engagement_type_validation_status": item.get("engagement_type_validation_status"),
        "funnel_stage": item.get("funnel_stage"),
        "medical_book_status": item.get("medical_book_status"),
        "completed_shifts_count": item.get("completed_shifts_count") or 0,
        "first_booked_at": _optional_utc_iso(item.get("first_booked_at")),
        "first_shift_completed_at": _optional_utc_iso(item.get("first_shift_completed_at")),
        "fifth_shift_completed_at": _optional_utc_iso(item.get("fifth_shift_completed_at")),
        "merged_into_performer_id": item.get("merged_into_performer_id"),
        "rating": float(rating) if rating is not None else None,
        "booking_blocked": bool(item.get("booking_blocked")),
        "block_reason": item.get("block_reason"),
        "documents_status": item.get("documents_status"),
    }


def _optional_utc_iso(value: datetime | None) -> str | None:
    return utc_iso(as_aware(value)) if value is not None else None


def _public_offer_response(offer: dict) -> dict:
    result = {key: value for key, value in offer.items() if key not in PUBLIC_OFFER_HIDDEN_FIELDS}
    result["expires_at"] = utc_iso(as_aware(result["expires_at"]))
    result["sent_at"] = utc_iso(as_aware(result["sent_at"]))
    return result


def _public_performer_response(performer: dict) -> dict:
    result = {key: value for key, value in performer.items() if key not in PUBLIC_PERFORMER_HIDDEN_FIELDS}
    result["person_id"] = _person_id_str(result.get("person_id"))
    return result


def _assignment_response(assignment: dict) -> dict:
    return {
        "id": assignment["id"],
        "shift_id": assignment["shift_id"],
        "performer_id": assignment["performer_id"],
        "status": assignment["status"],
        "engagement_type": assignment.get("engagement_type"),
        "assigned_at": _optional_utc_iso(assignment.get("assigned_at")),
    }


def performer_readiness_reasons(performer: dict) -> list[str]:
    reasons: list[str] = []
    if not performer.get("engagement_type"):
        reasons.append("engagement_type_missing")
    if performer.get("engagement_type_validation_status") != "verified":
        reasons.append("engagement_type_not_verified")
    funnel_stage = performer.get("funnel_stage")
    if not funnel_stage:
        reasons.append("funnel_stage_missing")
    elif funnel_stage not in READY_FUNNEL_STAGES:
        reasons.append("funnel_stage_not_ready")
    return reasons


def creates_completion_fact(new_status: ShiftStatus | str, close_reason: CloseReason | str | None) -> bool:
    if str(new_status) == ShiftStatus.SETTLE:
        return True
    return str(new_status) == ShiftStatus.CLOSED and str(close_reason) == CloseReason.PAID


def event_payload(event_type: str, payload: dict, correlation_id: str | None = None, actor: dict | None = None) -> dict:
    return {
        "eventId": f"evt_{uuid4().hex}",
        "eventType": event_type,
        "occurredAt": utcnow(),
        "producer": settings.service_name,
        "correlationId": correlation_id or f"corr_{uuid4().hex}",
        "actor": actor or {},
        "payload": payload,
    }


def emit(event_type: str, payload: dict, correlation_id: str | None = None, actor: dict | None = None) -> None:
    publish_event(event_type, event_payload(event_type, payload, correlation_id, actor))


def emit_shift_status_changed(
    shift_id: str,
    previous_status: str,
    new_status: ShiftStatus | str,
    reason: str | None,
    correlation_id: str,
) -> None:
    event = {
        "event_id": str(uuid4()),
        "event_type": "operations.shift.status_changed",
        "schema_version": 1,
        "occurred_at": utc_iso(utcnow()),
        "correlation_id": correlation_id,
        "producer": settings.service_name,
        "shift_id": shift_id,
        "previous_status": previous_status,
        "new_status": str(new_status),
        "reason": reason,
    }
    publish_event("operations.shift.status_changed", event, key=shift_id)


def token_hash(token: str) -> str:
    return sha256(token.encode("utf-8")).hexdigest()


def public_offer_url(token: str) -> str:
    return f"/public/shift-offers/{token}"


def reporting_period_close_datetime(starts_at: datetime) -> datetime:
    starts_at = as_aware(starts_at)
    year = starts_at.year + (1 if starts_at.month == 12 else 0)
    month = 1 if starts_at.month == 12 else starts_at.month + 1
    return datetime.combine(date(year, month, 10), time.max, tzinfo=timezone.utc)


def ensure_open_reporting_period(starts_at: datetime) -> None:
    if utcnow() > reporting_period_close_datetime(starts_at):
        raise HTTPException(
            status_code=status.HTTP_409_CONFLICT,
            detail={"code": "reporting_period_closed", "message": "Cannot create shift in closed reporting period"},
        )


def make_history(shift: dict, new_status: ShiftStatus, reason: str | None = None, actor_user_id: str | None = None, actor_person_id: int | None = None, actor_display_name: str | None = None) -> dict:
    previous_status = shift["status"]
    if new_status not in ALLOWED_TRANSITIONS[ShiftStatus(previous_status)]:
        raise HTTPException(
            status_code=status.HTTP_409_CONFLICT,
            detail={"code": "invalid_shift_transition", "from": previous_status, "to": new_status},
        )
    return {
        "id": str(uuid4()),
        "shift_id": shift["id"],
        "from_status": previous_status,
        "to_status": new_status,
        "transition_code": f"{previous_status}->{new_status}",
        "reason": reason,
        "actor_user_id": actor_user_id,
        "actor_person_id": actor_person_id,
        "actor_display_name": actor_display_name,
        "occurred_at": utcnow(),
        "correlation_id": str(uuid4()),
        "metadata": {},
    }


def make_accept_history(shift_id: str) -> dict:
    now = utcnow()
    return {
        "id": str(uuid4()),
        "shift_id": shift_id,
        "from_status": ShiftStatus.SOURCING,
        "to_status": ShiftStatus.CHOICE,
        "transition_code": f"{ShiftStatus.SOURCING}->{ShiftStatus.CHOICE}",
        "reason": "first accepted wins",
        "actor_user_id": None,
        "occurred_at": now,
        "correlation_id": str(uuid4()),
        "metadata": {},
    }


def get_offer_context_or_404(token: str) -> tuple[dict, dict, dict]:
    context = storage.get_offer_context(token_hash(token))
    if context is None:
        raise HTTPException(status_code=404, detail={"code": "offer_token_not_found"})
    return context


def offer_availability(offer: dict, shift: dict) -> dict:
    if utcnow() >= as_aware(offer["expires_at"]):
        return {"available": False, "reason": "token_expired"}
    if shift.get("assigned_performer_id"):
        return {"available": False, "reason": "shift_already_assigned"}
    if offer["status"] in {OfferStatus.LOST, OfferStatus.EXPIRED, OfferStatus.CANCELLED, OfferStatus.DECLINED}:
        return {"available": False, "reason": f"offer_{offer['status']}"}
    if shift["status"] != ShiftStatus.SOURCING:
        return {"available": False, "reason": "shift_not_sourcing"}
    return {"available": True, "reason": None}


def api_error(status_code: int, code: str, message: str | None = None, **extra: Any) -> HTTPException:
    detail: dict[str, Any] = {"code": code}
    if message is not None:
        detail["message"] = message
    detail.update(extra)
    return HTTPException(status_code=status_code, detail=detail)


def raise_booking_error(exc: BookingError) -> None:
    raise HTTPException(status_code=exc.status_code, detail=exc.detail())


def validate_idempotency_key(value: str | None) -> str:
    if not value or not str(value).strip():
        raise api_error(422, "validation_error", "Idempotency-Key header is required")
    normalized = str(value).strip()
    try:
        UUID(normalized)
    except (ValueError, TypeError, AttributeError):
        raise api_error(422, "validation_error", "Idempotency-Key header must be a UUID") from None
    return normalized


def idempotency_request_hash(parts: dict[str, Any]) -> str:
    encoded = json.dumps(parts, sort_keys=True, separators=(",", ":"), default=str).encode("utf-8")
    return sha256(encoded).hexdigest()


def _money_payload(rate: Any, currency: Any, unit: Any, total: Any) -> dict[str, Any]:
    currency_value = currency.strip() if isinstance(currency, str) else (currency or "RUB")
    return {
        "rate": _money_string(rate),
        "currency": currency_value,
        "unit": unit,
        "total": _money_string(total),
    }


def _build_booking_response(
    connection,
    result: dict[str, Any],
    performer: dict[str, Any],
    now: datetime,
) -> dict[str, Any]:
    assignment = result["assignment"]
    shift = result["shift"]
    deadline_hours = int(storage._get_setting_conn(connection, "cancellation_deadline_hours", 24) or 24)
    catalog_row = storage.get_catalog_shift(
        str(shift["id"]),
        performer_id=str(performer["id"]),
        now=now,
        connection=connection,
    )
    catalog_item = build_catalog_item(catalog_row, performer, now, deadline_hours) if catalog_row else {
        "shift_id": str(shift["id"]),
        "status": shift["status"],
        "starts_at": utc_iso(as_aware(shift["starts_at"])),
        "ends_at": utc_iso(as_aware(shift["ends_at"])),
    }
    starts_at = as_aware(shift["starts_at"])
    return {
        "booking_id": str(assignment["id"]),
        "shift_id": str(shift["id"]),
        "status": "booked",
        "source": result.get("source") or assignment.get("source") or "catalog",
        "booked_at": utc_iso(as_aware(assignment["assigned_at"])),
        "engagement_type": assignment.get("engagement_type"),
        "shift": catalog_item,
        "pay": _money_payload(
            assignment.get("pay_rate"),
            assignment.get("pay_currency"),
            assignment.get("pay_unit"),
            assignment.get("pay_total"),
        ),
        "cancellation": {
            "allowed_until": utc_iso(starts_at - timedelta(hours=deadline_hours)),
            "deadline_hours": deadline_hours,
        },
    }


def validate_positive_rate(value: Any) -> Decimal:
    if value is None or isinstance(value, bool):
        raise api_error(422, "invalid_rate", "pay_rate must be a positive decimal with at most two decimals")
    try:
        rate = Decimal(str(value))
    except (InvalidOperation, ValueError, TypeError):
        raise api_error(422, "invalid_rate", "pay_rate must be a positive decimal with at most two decimals") from None
    if not rate.is_finite() or rate <= 0:
        raise api_error(422, "invalid_rate", "pay_rate must be greater than zero")
    quantized = rate.quantize(MONEY_QUANTUM, rounding=ROUND_HALF_UP)
    if quantized != rate:
        raise api_error(422, "invalid_rate", "pay_rate must have at most two decimal places")
    if quantized >= Decimal("10000000000"):
        raise api_error(422, "invalid_rate", "pay_rate is out of range")
    return quantized


def validate_pay_currency(value: str | None) -> str:
    if value is None:
        return "RUB"
    if not isinstance(value, str) or value.strip().upper() != "RUB":
        raise api_error(422, "unsupported_currency", "Only RUB currency is supported")
    return "RUB"


def validate_pay_unit(value: str | None) -> str:
    if value is None:
        return "shift"
    if value not in PAY_UNITS:
        raise api_error(422, "validation_error", "pay_unit must be shift or hour")
    return value


def validate_shift_requirements(engagement_type: str | None, medical_book_status: str | None) -> None:
    if engagement_type is not None and engagement_type not in ENGAGEMENT_TYPES:
        raise api_error(422, "validation_error", "required_engagement_type must be gph or self_employed")
    if medical_book_status is not None and medical_book_status not in MEDICAL_BOOK_STATUSES:
        raise api_error(422, "validation_error", "required_medical_book_status must be none, non_food or food")


def validate_uuid_value(value: str | None, field_name: str) -> str | None:
    if value is None:
        return None
    try:
        return str(UUID(str(value)))
    except (ValueError, TypeError, AttributeError):
        raise api_error(422, "validation_error", f"{field_name} must be a UUID string") from None


def resolve_rate_line(rate_line_id: str, client_id: str | None = None) -> dict[str, Any]:
    normalized = validate_uuid_value(rate_line_id, "rate_line_id")
    line = storage.get_rate_line(normalized) if normalized else None
    if line is None:
        raise api_error(404, "rate_line_not_found", "Rate line not found")
    if line.get("card_status") == "archived":
        raise api_error(409, "rate_card_archived", "Rate card is archived")
    if client_id is not None and str(line.get("client_id")) != str(client_id):
        raise api_error(422, "validation_error", "rate_line_id belongs to another client")
    return {
        "rate_line_id": line["id"],
        "pay_rate": Decimal(str(line["pay_rate"])).quantize(MONEY_QUANTUM, rounding=ROUND_HALF_UP),
        "pay_currency": validate_pay_currency(line.get("currency") or "RUB"),
        "pay_unit": validate_pay_unit(line.get("pay_unit") or "shift"),
    }


def serialize_rate_card(card: dict) -> dict:
    return {
        "id": card["id"],
        "client_id": card["client_id"],
        "name": card["name"],
        "currency": (card.get("currency") or "RUB").strip() if isinstance(card.get("currency"), str) else "RUB",
        "status": card["status"],
        "valid_from": card["valid_from"].isoformat() if hasattr(card["valid_from"], "isoformat") else card["valid_from"],
        "valid_to": card["valid_to"].isoformat() if card.get("valid_to") is not None and hasattr(card["valid_to"], "isoformat") else card.get("valid_to"),
        "created_at": utc_iso(as_aware(card["created_at"])),
        "updated_at": utc_iso(as_aware(card["updated_at"])),
    }


def serialize_rate_line(line: dict) -> dict:
    return {
        "id": line["id"],
        "card_id": line["card_id"],
        "engagement_type": line["engagement_type"],
        "pay_unit": line["pay_unit"],
        "pay_rate": _money_string(line["pay_rate"]),
    }


def _parse_query_datetime(value: str | datetime, field_name: str) -> datetime:
    if isinstance(value, datetime):
        return as_aware(value).astimezone(timezone.utc)
    try:
        parsed = datetime.fromisoformat(value.replace("Z", "+00:00"))
    except (ValueError, TypeError, AttributeError):
        raise api_error(422, "invalid_period", f"{field_name} must be an RFC 3339 date-time") from None
    return as_aware(parsed).astimezone(timezone.utc)


def _catalog_filter_hash(
    *,
    starts_at_from: str | None,
    starts_at_to: str | None,
    city: str | None,
    country_code: str | None,
    client_id: str | None,
    engagement_type: str | None,
    medical_book_status: str | None,
    min_rate: Decimal | None,
    eligible_only: bool,
) -> str:
    payload = {
        "starts_at_from": starts_at_from,
        "starts_at_to": starts_at_to,
        "city": city,
        "country_code": country_code,
        "client_id": client_id,
        "engagement_type": engagement_type,
        "medical_book_status": medical_book_status,
        "min_rate": _money_string(min_rate) if min_rate is not None else None,
        "eligible_only": eligible_only,
    }
    return sha256(json.dumps(payload, sort_keys=True, separators=(",", ":")).encode("utf-8")).hexdigest()


_cursor_secret_warned = False


def _cursor_secret() -> bytes:
    global _cursor_secret_warned
    secret = (
        settings.service_client_secret
        or settings.oms5_internal_service_secret
        or settings.oms2_service_secret
    )
    if not secret:
        if not _cursor_secret_warned:
            logger.warning("Catalog cursor signing uses an insecure development fallback secret")
            _cursor_secret_warned = True
        secret = "oms5-catalog-cursor"
    return secret.encode("utf-8")


def encode_catalog_cursor(starts_at: datetime, shift_id: str, filter_hash: str) -> str:
    body = {
        "starts_at": utc_iso(as_aware(starts_at)),
        "id": shift_id,
        "filter_hash": filter_hash,
    }
    raw = json.dumps(body, sort_keys=True, separators=(",", ":")).encode("utf-8")
    signature = hmac.new(_cursor_secret(), raw, sha256).hexdigest()
    envelope = {"body": body, "signature": signature}
    encoded = base64.urlsafe_b64encode(json.dumps(envelope, separators=(",", ":")).encode("utf-8")).decode("ascii")
    return encoded.rstrip("=")


def decode_catalog_cursor(cursor: str, filter_hash: str) -> tuple[datetime, str]:
    if not isinstance(cursor, str) or not cursor:
        raise api_error(422, "invalid_cursor", "Cursor is invalid")
    try:
        padded = cursor + "=" * (-len(cursor) % 4)
        raw = base64.urlsafe_b64decode(padded.encode("ascii"))
        envelope = json.loads(raw.decode("utf-8"))
        if not isinstance(envelope, dict) or not isinstance(envelope.get("body"), dict):
            raise ValueError("invalid envelope")
        body = envelope["body"]
        signature = envelope.get("signature")
        if not isinstance(signature, str):
            raise ValueError("missing signature")
        body_raw = json.dumps(body, sort_keys=True, separators=(",", ":")).encode("utf-8")
        expected = hmac.new(_cursor_secret(), body_raw, sha256).hexdigest()
        if not compare_digest(signature, expected):
            raise ValueError("bad signature")
        if body.get("filter_hash") != filter_hash:
            raise ValueError("filter mismatch")
        raw_starts_at = str(body["starts_at"])
        starts_at = datetime.fromisoformat(raw_starts_at.replace("Z", "+00:00"))
        starts_at = as_aware(starts_at).astimezone(timezone.utc)
        shift_id = str(body["id"])
        UUID(shift_id)
        return starts_at, shift_id
    except (ValueError, TypeError, KeyError, binascii.Error, json.JSONDecodeError, UnicodeDecodeError):
        raise api_error(422, "invalid_cursor", "Cursor is invalid") from None


def _parse_booking_datetime(value: str | datetime | None, field_name: str) -> datetime | None:
    if value is None:
        return None
    if isinstance(value, datetime):
        return as_aware(value).astimezone(timezone.utc)
    try:
        parsed = datetime.fromisoformat(str(value).replace("Z", "+00:00"))
    except (ValueError, TypeError, AttributeError):
        raise api_error(422, "validation_error", f"{field_name} must be an RFC 3339 date-time") from None
    return as_aware(parsed).astimezone(timezone.utc)


def _normalize_booking_statuses(status: Any) -> list[str]:
    if status is None:
        return []
    values: list[str] = []
    raw_values = status if isinstance(status, (list, tuple)) else [status]
    for raw in raw_values:
        if not isinstance(raw, str):
            raise api_error(422, "validation_error", "status must be booked, completed or cancelled")
        parts = raw.split(",")
        for part in parts:
            item = part.strip()
            if not item or item not in {"booked", "completed", "cancelled"}:
                raise api_error(422, "validation_error", "status must be booked, completed or cancelled")
            if item not in values:
                values.append(item)
    return sorted(values)


def _booking_filter_hash(
    *,
    person_id: int,
    statuses: list[str],
    starts_at_from: datetime | None,
    starts_at_to: datetime | None,
    order: str,
) -> str:
    payload = {
        "person_id": int(person_id),
        "statuses": statuses,
        "starts_at_from": utc_iso(starts_at_from) if starts_at_from is not None else None,
        "starts_at_to": utc_iso(starts_at_to) if starts_at_to is not None else None,
        "order": order,
    }
    return sha256(json.dumps(payload, sort_keys=True, separators=(",", ":")).encode("utf-8")).hexdigest()


def encode_booking_cursor(starts_at: datetime, assignment_id: str, order: str, filter_hash: str) -> str:
    body = {
        "starts_at": utc_iso(as_aware(starts_at)),
        "id": assignment_id,
        "order": order,
        "filter_hash": filter_hash,
    }
    raw = json.dumps(body, sort_keys=True, separators=(",", ":")).encode("utf-8")
    signature = hmac.new(_cursor_secret(), b"booking:" + raw, sha256).hexdigest()
    envelope = {"body": body, "signature": signature}
    return base64.urlsafe_b64encode(
        json.dumps(envelope, separators=(",", ":")).encode("utf-8")
    ).decode("ascii").rstrip("=")


def decode_booking_cursor(cursor: str, filter_hash: str, order: str) -> tuple[datetime, str]:
    if not isinstance(cursor, str) or not cursor:
        raise api_error(422, "invalid_cursor", "Cursor is invalid")
    try:
        padded = cursor + "=" * (-len(cursor) % 4)
        raw = base64.urlsafe_b64decode(padded.encode("ascii"))
        envelope = json.loads(raw.decode("utf-8"))
        if not isinstance(envelope, dict) or not isinstance(envelope.get("body"), dict):
            raise ValueError("invalid envelope")
        body = envelope["body"]
        signature = envelope.get("signature")
        if not isinstance(signature, str):
            raise ValueError("missing signature")
        body_raw = json.dumps(body, sort_keys=True, separators=(",", ":")).encode("utf-8")
        expected = hmac.new(_cursor_secret(), b"booking:" + body_raw, sha256).hexdigest()
        if not compare_digest(signature, expected):
            raise ValueError("bad signature")
        if body.get("filter_hash") != filter_hash:
            raise ValueError("filter mismatch")
        if body.get("order") != order:
            raise ValueError("order mismatch")
        raw_starts_at = str(body["starts_at"])
        parsed = datetime.fromisoformat(raw_starts_at.replace("Z", "+00:00"))
        starts_at = as_aware(parsed).astimezone(timezone.utc)
        assignment_id = str(body["id"])
        UUID(assignment_id)
        return starts_at, assignment_id
    except (ValueError, TypeError, KeyError, binascii.Error, json.JSONDecodeError, UnicodeDecodeError):
        raise api_error(422, "invalid_cursor", "Cursor is invalid") from None


def _serialize_booking_history_item(row: dict[str, Any]) -> dict[str, Any]:
    timesheet = None
    if int(row.get("timesheet_count") or 0) > 0:
        hours = Decimal(str(row.get("timesheet_hours") or 0)).quantize(
            MONEY_QUANTUM, rounding=ROUND_HALF_UP
        )
        timesheet = {
            "status": row.get("timesheet_status"),
            "hours": float(hours),
        }
    rating_delta = None
    if row.get("rating_delta") is not None:
        rating_delta = float(
            Decimal(str(row["rating_delta"])).quantize(MONEY_QUANTUM, rounding=ROUND_HALF_UP)
        )
    pay = _money_payload(
        row.get("pay_rate"),
        row.get("pay_currency"),
        row.get("pay_unit"),
        row.get("pay_total"),
    )
    return {
        "booking_id": str(row["assignment_id"]),
        "shift_id": str(row["shift_id"]),
        "status": row["booking_status"],
        "starts_at": utc_iso(as_aware(row["starts_at"])),
        "ends_at": utc_iso(as_aware(row["ends_at"])),
        "timezone": row.get("timezone") or CATALOG_DEFAULT_TIMEZONE,
        "client": {
            "name": row.get("client_name"),
            "object_name": row.get("object_name"),
        },
        "location": {
            "address": row.get("address"),
            "city": row.get("city"),
        },
        "pay": pay,
        "booked_at": _optional_utc_iso(row.get("assigned_at")),
        "completed_at": _optional_utc_iso(row.get("completed_at")),
        "cancelled_at": _optional_utc_iso(row.get("cancelled_at")),
        "cancel_reason_code": row.get("cancel_reason_code"),
        "cancel_initiator": row.get("cancel_initiator"),
        "rating_delta": rating_delta,
        "rating_status": row.get("rating_status") or "none",
        "timesheet": timesheet,
    }


def calculate_pay_total(rate: Decimal, unit: str, starts_at: datetime, ends_at: datetime) -> Decimal:
    if unit == "shift":
        return rate.quantize(MONEY_QUANTUM, rounding=ROUND_HALF_UP)
    delta = as_aware(ends_at) - as_aware(starts_at)
    seconds = Decimal(delta.days * 86400 + delta.seconds) + (Decimal(delta.microseconds) / Decimal(1_000_000))
    hours = seconds / Decimal(3600)
    return (rate * hours).quantize(MONEY_QUANTUM, rounding=ROUND_HALF_UP)


def build_catalog_item(
    row: dict,
    performer: dict | None,
    now: datetime,
    deadline_hours: int,
) -> dict:
    starts_at = as_aware(row["starts_at"])
    ends_at = as_aware(row["ends_at"])
    pay_rate = row.get("pay_rate")
    pay_unit = (row.get("pay_unit") or "shift")
    pay_currency = (row.get("pay_currency") or "RUB")
    if isinstance(pay_currency, str):
        pay_currency = pay_currency.strip() or "RUB"
    if pay_rate is not None:
        rate_decimal = Decimal(str(pay_rate)).quantize(MONEY_QUANTUM, rounding=ROUND_HALF_UP)
        total = calculate_pay_total(rate_decimal, pay_unit, starts_at, ends_at)
        pay = {
            "rate": format(rate_decimal, "f"),
            "currency": pay_currency,
            "unit": pay_unit,
            "total": format(total, "f"),
        }
    else:
        pay = {"rate": None, "currency": pay_currency, "unit": pay_unit, "total": None}
    timezone_name = row.get("timezone")
    if not timezone_name or not str(timezone_name).strip():
        timezone_name = CATALOG_DEFAULT_TIMEZONE
    country_code = row.get("country_code")
    if isinstance(country_code, str):
        country_code = country_code.strip() or None
    active_offer = None
    if row.get("active_offer_id") is not None:
        active_offer = {
            "offer_id": str(row["active_offer_id"]),
            "expires_at": utc_iso(as_aware(row["active_offer_expires_at"])),
        }
    return {
        "shift_id": str(row["id"]),
        "status": row["status"],
        "starts_at": utc_iso(starts_at),
        "ends_at": utc_iso(ends_at),
        "timezone": timezone_name,
        "client": {
            "id": str(row["client_id"]),
            "name": row.get("client_name"),
            "object_name": row.get("object_name"),
        },
        "location": {
            "address": row.get("address"),
            "city": row.get("city"),
            "country_code": country_code,
            "lat": row.get("lat"),
            "lon": row.get("lon"),
        },
        "requirements": {
            "engagement_type": row.get("required_engagement_type"),
            "medical_book_status": row.get("required_medical_book_status"),
        },
        "pay": pay,
        "cancellation_deadline_hours": deadline_hours,
        "available_slots": 0 if row.get("has_active_assignment") else 1,
        "publish_at": _optional_utc_iso(row.get("publish_at")),
        "booked_by_me": bool(row.get("booked_by_me")),
        "active_offer": active_offer,
        "eligibility": evaluate_performer_eligibility(performer, row, now),
    }


def build_booking_summary(
    assignment: dict | None,
    shift_row: dict,
    deadline_hours: int,
) -> dict | None:
    if assignment is None:
        return None
    assignment_status = assignment.get("status")
    close_reason = shift_row.get("close_reason")
    failure_reason = shift_row.get("failure_reason")
    if (
        assignment_status == "cancelled"
        or assignment.get("removed_at") is not None
        or close_reason in ("canceled", "deleted")
        or failure_reason == "absence"
    ):
        status_value = "cancelled"
    elif (
        assignment_status == "completed"
        or assignment.get("completed_at") is not None
        or close_reason == "paid"
    ):
        status_value = "completed"
    else:
        status_value = "booked"
    cancelled_at = assignment.get("removed_at") if status_value == "cancelled" else None
    if status_value == "completed":
        rating_status = "pending"
    elif status_value == "cancelled":
        removed_at = assignment.get("removed_at")
        allowed_until = as_aware(shift_row["starts_at"]) - timedelta(hours=deadline_hours)
        rating_status = (
            "pending"
            if removed_at is not None and as_aware(removed_at) > allowed_until
            else "none"
        )
    else:
        rating_status = "none"
    return {
        "booking_id": str(assignment["id"]),
        "status": status_value,
        "booked_at": _optional_utc_iso(assignment.get("assigned_at")),
        "cancelled_at": _optional_utc_iso(cancelled_at),
        "rating_delta": None,
        "rating_status": rating_status,
    }


@app.post("/clients", status_code=status.HTTP_201_CREATED)
def create_client(payload: ClientCreate, principal: dict = Depends(require_principal)) -> dict:
    require_operator(principal)
    parent = payload.parent_client_id
    parent_row = None
    if parent is not None:
        parent_row = storage.get_client(parent)
        if parent_row is None:
            raise HTTPException(status_code=404, detail={"code": "client_not_found"})
        if storage.client_depth(parent) + 1 > 3:
            raise HTTPException(status_code=422, detail={"code": "invalid_parent_type", "message": "Client hierarchy is limited to three levels"})
    if payload.client_type_code == "head" and parent is not None:
        raise HTTPException(status_code=422, detail={"code": "invalid_parent_type", "message": "head must not have a parent"})
    if payload.client_type_code == "division":
        if parent is None or parent_row is None or parent_row.get("client_type_code") != "head":
            raise HTTPException(status_code=422, detail={"code": "invalid_parent_type", "message": "division must have a head parent"})
    if payload.client_type_code == "object":
        if parent is not None and (parent_row is None or parent_row.get("client_type_code") != "division"):
            raise HTTPException(status_code=422, detail={"code": "invalid_parent_type", "message": "object must have a division parent or be autonomous"})
    item = {"id": str(uuid4()), **payload.model_dump(), "created_at": utcnow()}
    item = storage.create_client(item)
    emit("operations.client_created", item)
    return item


@app.post("/internal/performers/sync")
def sync_performer(payload: PerformerSync, _: None = Depends(require_service_token)) -> dict:
    person_id = resolve_performer_person_id(payload)
    existing = storage.get_performer_by_person_id(person_id)
    if existing is not None and int(existing.get("source_version") or 0) >= payload.source_version:
        return _performer_response(existing)

    item = {
        "id": existing["id"] if existing else str(uuid4()),
        "person_id": person_id,
        "display_name": payload.display_name,
        "email": payload.email,
        "phone": payload.phone,
        "status": payload.status,
        "source_version": payload.source_version,
        "synced_at": utcnow(),
        "engagement_type": payload.engagement_type,
        "engagement_type_validation_status": payload.engagement_type_validation_status,
        "funnel_stage": payload.funnel_stage,
        "medical_book_status": payload.medical_book_status,
        "completed_shifts_count": payload.completed_shifts_count,
        "first_booked_at": payload.first_booked_at,
        "first_shift_completed_at": payload.first_shift_completed_at,
        "fifth_shift_completed_at": payload.fifth_shift_completed_at,
    }
    provided = payload.model_fields_set
    for field_name in ("rating", "booking_blocked", "block_reason", "documents_status"):
        if field_name in provided:
            item[field_name] = getattr(payload, field_name)
    item = storage.sync_performer(item, created=existing is None)
    emit("operations.performer.created" if existing is None else "operations.performer.updated", item)
    return _performer_response(item)


@app.get("/internal/performers/by-person/{person_id}")
def get_performer_by_person(person_id: str, _: None = Depends(require_service_token)) -> dict:
    try:
        resolved = int(person_id)
    except (TypeError, ValueError):
        raise HTTPException(status_code=422, detail={"code": "validation_error", "message": "person_id must be a decimal BIGINT string"}) from None
    performer = storage.get_performer_by_person_id(resolved)
    if performer is None:
        raise HTTPException(status_code=404, detail={"code": "performer_not_found", "message": "Performer not found"})
    return _performer_response(performer)


@app.get("/performers/{performer_id}")
def get_performer(
    performer_id: str,
    _: None = Depends(require_service_token),
    _principal: dict = Depends(require_principal),
) -> dict:
    try:
        UUID(performer_id)
    except (TypeError, ValueError):
        raise HTTPException(status_code=422, detail={"code": "invalid_uuid_format", "message": "performer_id must be a UUID string"}) from None
    performer = storage.get_performer(performer_id)
    if performer is None:
        raise HTTPException(status_code=404, detail={"code": "performer_not_found", "message": "Performer not found"})
    return _performer_response(performer)


@app.post("/shifts", status_code=status.HTTP_201_CREATED)
def create_shift(payload: ShiftCreate, principal: dict = Depends(require_principal)) -> dict:
    client = storage.get_client(payload.client_id)
    if client is None:
        raise HTTPException(status_code=404, detail={"code": "client_not_found"})
    if client.get("client_type_code") != "object":
        raise HTTPException(status_code=422, detail={"code": "invalid_client_type", "message": "shifts.client_id must reference an object node"})
    roles = set(principal.get("roles") or [])
    if "external_user" in roles and not roles.intersection(OPS_ROLES):
        organization_id = principal.get("organization_id")
        if not organization_id or not storage.client_within_scope(organization_id, payload.client_id):
            raise HTTPException(status_code=403, detail={"code": "organization_scope_violation", "message": "Client is outside the user's organization"})
    else:
        require_operator(principal)
    ensure_open_reporting_period(payload.starts_at)
    validate_shift_requirements(payload.required_engagement_type, payload.required_medical_book_status)

    if payload.rate_line_id is not None and (
        payload.pay_rate is not None or payload.pay_unit is not None or payload.pay_currency is not None
    ):
        raise api_error(422, "rate_source_conflict", "rate_line_id cannot be combined with explicit pay fields")

    publish_at = as_aware(payload.publish_at).astimezone(timezone.utc) if payload.publish_at is not None else None
    if payload.rate_line_id is not None:
        rate_values = resolve_rate_line(payload.rate_line_id, payload.client_id)
        pay_rate = rate_values["pay_rate"]
        pay_currency = rate_values["pay_currency"]
        pay_unit = rate_values["pay_unit"]
        rate_line_id = rate_values["rate_line_id"]
    else:
        pay_currency = validate_pay_currency(payload.pay_currency)
        pay_unit = validate_pay_unit(payload.pay_unit)
        pay_rate = validate_positive_rate(payload.pay_rate) if payload.pay_rate is not None else None
        rate_line_id = None
    if pay_rate is None and publish_at is not None:
        raise api_error(422, "pay_rate_required", "pay_rate is required to publish shift")

    now = utcnow()
    item = {
        "id": str(uuid4()),
        **payload.model_dump(),
        "publish_at": publish_at,
        "required_engagement_type": payload.required_engagement_type,
        "required_medical_book_status": payload.required_medical_book_status,
        "pay_rate": pay_rate,
        "pay_currency": pay_currency,
        "pay_unit": pay_unit,
        "rate_line_id": rate_line_id,
        "description": payload.description,
        "on_site_contact": payload.on_site_contact,
        "status": ShiftStatus.DRAFT,
        "assigned_performer_id": None,
        "assigned_performer_person_id": None,
        "close_reason": None,
        "failure_reason": None,
        "auto_closed": False,
        "auto_close_reason": None,
        "version": 0,
        "created_at": now,
        "updated_at": now,
        "created_by_user_id": principal.get("user_id"),
        "created_by_person_id": principal_person_id(principal),
        "created_by_display_name": principal.get("display_name"),
    }
    item = storage.create_shift(item)
    item = _serialize_shift_author(item)
    emit("operations.shift.created", item)
    return item


@app.post("/shifts/{shift_id}/transition")
def transition_shift(shift_id: str, payload: ShiftTransition, principal: dict = Depends(require_principal)) -> dict:
    require_operator(principal)
    if payload.new_status == ShiftStatus.CLOSED and not payload.close_reason:
        raise HTTPException(status_code=422, detail="close_reason is required when closing shift")
    actor_user_id = principal.get("user_id")
    actor_person_id = principal_person_id(principal)
    actor_display_name = principal.get("display_name")
    with storage.connection() as connection:
        shift = storage.get_shift(shift_id, for_update=True, connection=connection)
        if shift is None:
            raise HTTPException(status_code=404, detail="Shift not found")
        history = make_history(shift, payload.new_status, payload.reason, actor_user_id, actor_person_id, actor_display_name)
        if payload.new_status == ShiftStatus.SOURCING and shift.get("pay_rate") is None:
            raise api_error(422, "pay_rate_required", "pay_rate is required to move shift to sourcing")
        if (
            history["from_status"] == ShiftStatus.CONFIRM
            and payload.new_status == ShiftStatus.SOURCING
            and "publish_at" in payload.model_fields_set
        ):
            shift["publish_at"] = (
                as_aware(payload.publish_at).astimezone(timezone.utc) if payload.publish_at is not None else None
            )
        explicit_version: int | None = None
        try:
            if history["from_status"] == ShiftStatus.CHOICE and payload.new_status == ShiftStatus.SOURCING:
                cancelled = storage.cancel_active_assignment_tx(
                    connection,
                    shift,
                    cancelled_by="operator",
                    reason_code=(payload.reason or "operator_reassignment")[:64],
                    now=history["occurred_at"],
                    actor_user_id=actor_user_id,
                    actor_person_id=actor_person_id,
                    actor_display_name=actor_display_name,
                    clear_shift_assignment=True,
                )
                if cancelled is not None:
                    explicit_version = int(cancelled["shift_version"])
                    history["metadata"] = {"cancelled_by": "operator"}
            if payload.new_status == ShiftStatus.CLOSED and str(payload.close_reason) in {CloseReason.CANCELED, CloseReason.DELETED}:
                cancelled = storage.cancel_active_assignment_tx(
                    connection,
                    shift,
                    cancelled_by="system",
                    reason_code=str(payload.close_reason)[:64],
                    now=history["occurred_at"],
                    actor_user_id=actor_user_id,
                    actor_person_id=actor_person_id,
                    actor_display_name=actor_display_name,
                    clear_shift_assignment=False,
                )
                if cancelled is not None:
                    explicit_version = int(cancelled["shift_version"])
            if creates_completion_fact(payload.new_status, payload.close_reason):
                fact = storage.prepare_shift_completion(connection, shift, history["occurred_at"])
                if fact is not None:
                    completed_event_id = str(uuid4())
                    events = [
                        {
                            "topic": outbox_module.TOPIC_SHIFT,
                            "aggregate_type": "shift",
                            "aggregate_id": shift_id,
                            "event_type": "operations.shift.completed",
                            "event_id": completed_event_id,
                            "payload": {
                                "assignment_id": fact["assignment_id"],
                                "person_id": fact["person_id"],
                                "performer_id": fact["performer_id"],
                                "shift_id": shift_id,
                                "completed_at": utc_iso(fact["occurred_at"]),
                            },
                            "person_id": fact["person_id"],
                            "assignment_id": fact["assignment_id"],
                            "occurred_at": history["occurred_at"],
                            "current_version": shift.get("version"),
                            "mirror": "shift",
                        },
                        {
                            "topic": outbox_module.TOPIC_PERFORMER,
                            "aggregate_type": "performer",
                            "aggregate_id": str(fact["person_id"]),
                            "event_type": "operations.shift.completed",
                            "payload": fact["payload"],
                            "person_id": fact["person_id"],
                            "assignment_id": fact["assignment_id"],
                            "occurred_at": history["occurred_at"],
                        },
                    ]
                    versions = storage._emit_events(connection, events)
                    explicit_version = int(versions[(outbox_module.TOPIC_SHIFT, "shift", shift_id)])
                    storage.insert_rating_pending_event(
                        connection,
                        assignment_id=fact["assignment_id"],
                        shift_id=shift_id,
                        person_id=fact["person_id"],
                        source_event_id=completed_event_id,
                        occurred_at=fact["occurred_at"],
                        reason="completed",
                    )
            if payload.new_status == ShiftStatus.EXECUTION:
                storage.record_shift_started_event(connection, shift_id, history["occurred_at"])
        except BookingError as exc:
            raise_booking_error(exc)
        shift["status"] = payload.new_status
        shift["updated_at"] = utcnow()
        if payload.new_status == ShiftStatus.CLOSED:
            shift["close_reason"] = payload.close_reason
            shift["failure_reason"] = payload.failure_reason
            if str(payload.close_reason) == str(CloseReason.PAID):
                shift["rating_effect"] = "completed"
        if explicit_version is not None:
            shift = storage.update_shift(connection, shift, explicit_version=explicit_version)
        else:
            shift = storage.update_shift(connection, shift)
        history = storage.insert_history(connection, history)
    emit_shift_status_changed(shift_id, history["from_status"], history["to_status"], history["reason"], history["correlation_id"])
    if payload.new_status == ShiftStatus.CLOSED:
        emit("operations.shift.closed", {"shiftId": shift_id, "closeReason": shift["close_reason"], "failureReason": shift["failure_reason"]})
    return {"shift": _serialize_shift_author(shift), "history": _serialize_history(history)}


@app.get("/shifts/{shift_id}/history")
def get_shift_history(shift_id: str) -> list[dict]:
    if storage.get_shift(shift_id) is None:
        raise HTTPException(status_code=404, detail="Shift not found")
    return [_serialize_history(row) for row in storage.get_history(shift_id)]


@app.post("/shifts/{shift_id}/offer-campaigns")
def create_offer_campaign(shift_id: str, payload: OfferCampaignCreate, principal: dict = Depends(require_principal)) -> dict:
    require_operator(principal)
    actor_person_id = principal_person_id(principal)
    now = utcnow()
    with storage.connection() as connection:
        shift = storage.get_shift(shift_id, for_update=True, connection=connection)
        if shift is None:
            raise HTTPException(status_code=404, detail={"code": "shift_not_found"})
        if shift["status"] != ShiftStatus.SOURCING:
            raise HTTPException(status_code=409, detail={"code": "shift_not_sourcing"})
        performer_rows = {
            str(row["id"]): row
            for row in connection.execute(
                "SELECT * FROM performers WHERE id = ANY(%s)", (list(payload.performer_ids),)
            ).fetchall()
        }
        missing = [performer_id for performer_id in payload.performer_ids if performer_id not in performer_rows]
        if missing:
            raise HTTPException(status_code=404, detail={"code": "performers_not_found", "performerIds": missing})
        performers = [dict(performer_rows[performer_id]) for performer_id in payload.performer_ids]
        for performer in performers:
            performer = dict(performer)
            if performer.get("merged_into_performer_id"):
                raise HTTPException(status_code=409, detail={"code": "performer_merged", "message": "Merged performer profiles cannot receive new offers"})
            if performer.get("status") not in (None, "active"):
                raise HTTPException(status_code=409, detail={"code": "performer_inactive", "message": "Performer profile is not active"})
            if actor_person_id is not None and performer.get("person_id") == actor_person_id:
                raise HTTPException(status_code=409, detail={"code": "self_assignment_not_allowed", "message": "An operator cannot assign themselves to a shift"})
            eligibility = evaluate_performer_eligibility(performer, shift, now)
            reasons = list(dict.fromkeys(performer_readiness_reasons(performer) + eligibility["reasons"]))
            if reasons:
                raise HTTPException(
                    status_code=409,
                    detail={
                        "code": "performer_not_ready",
                        "message": "Performer is not ready for offers",
                        "performer_id": performer["id"],
                        "person_id": _person_id_str(performer.get("person_id")),
                        "reasons": reasons,
                    },
                )

        campaign = {
            "id": str(uuid4()),
            "shift_id": shift_id,
            "status": CampaignStatus.SENT,
            "created_by_user_id": principal.get("user_id"),
            "created_by_person_id": actor_person_id,
            "created_by_display_name": principal.get("display_name"),
            "created_at": now,
        }
        catalog_row = storage.get_catalog_shift(
            shift_id, performer_id=None, now=now, connection=connection
        )
        deadline_hours = int(storage._get_setting_conn(connection, "cancellation_deadline_hours", 24) or 24)
        if catalog_row is not None:
            catalog_item = build_catalog_item(catalog_row, None, now, deadline_hours)
            pay_summary = catalog_item["pay"]
            shift_summary = {
                "starts_at": catalog_item["starts_at"],
                "ends_at": catalog_item["ends_at"],
                "timezone": catalog_item["timezone"],
                "client_name": catalog_item["client"]["name"],
                "object_name": catalog_item["client"]["object_name"],
                "address": catalog_item["location"]["address"],
                "pay": pay_summary,
            }
        else:
            shift_summary = {
                "starts_at": utc_iso(as_aware(shift["starts_at"])),
                "ends_at": utc_iso(as_aware(shift["ends_at"])),
                "timezone": CATALOG_DEFAULT_TIMEZONE,
                "client_name": None,
                "object_name": None,
                "address": None,
                "pay": _money_payload(
                    shift.get("pay_rate"), shift.get("pay_currency"), shift.get("pay_unit"),
                    calculate_pay_total(
                        Decimal(str(shift["pay_rate"])) if shift.get("pay_rate") is not None else Decimal("0"),
                        shift.get("pay_unit") or "shift",
                        shift["starts_at"],
                        shift["ends_at"],
                    ) if shift.get("pay_rate") is not None else None,
                ),
            }
        offers = []
        delivery_events = []
        response_tokens = []
        base_offer_url = settings.offer_link_base_url.rstrip("/")
        for performer in performers:
            raw_token = token_urlsafe(32)
            response_tokens.append(raw_token)
            offer_id = str(uuid4())
            capability_url = f"{base_offer_url}/v1/shift-offers/{raw_token}"
            offer_row = {
                "id": offer_id,
                "campaign_id": campaign["id"],
                "shift_id": shift_id,
                "performer_id": str(performer["id"]),
                "status": OfferStatus.SENT,
                "token_hash": token_hash(raw_token),
                "expires_at": shift["starts_at"],
                "sent_at": now,
                "responded_at": None,
                "version": 1,
                "delivery_url_encrypted": storage.encrypt_offer_url(capability_url),
                "notification_requested_at": now,
            }
            offers.append(offer_row)
            delivery_events.append({
                "topic": outbox_module.TOPIC_OFFER,
                "aggregate_type": "offer",
                "aggregate_id": offer_id,
                "event_type": "operations.offer.delivery_requested",
                "payload": {
                    "offer_id": offer_id,
                    "campaign_id": campaign["id"],
                    "shift_id": shift_id,
                    "performer_id": str(performer["id"]),
                    "person_id": int(performer["person_id"]),
                    "expires_at": utc_iso(as_aware(shift["starts_at"])),
                    "template_code": "offer.invitation.v1",
                    "shift": shift_summary,
                },
                "person_id": int(performer["person_id"]),
                "occurred_at": now,
                "aggregate_version": 1,
            })
        stored_offers = storage.create_campaign_tx(connection, campaign, offers, delivery_events)
    created_offers = []
    for offer, raw_token in zip(stored_offers, response_tokens):
        created_offers.append(_offer_response(offer, raw_token))
    return {"campaign": _serialize_campaign(campaign), "offers": created_offers}


@app.get("/shifts/available")
def list_available_shifts(
    response: Response = None,  # type: ignore[assignment]
    starts_at_from: str | None = None,
    starts_at_to: str | None = None,
    city: str | None = None,
    country_code: str | None = None,
    client_id: str | None = None,
    engagement_type: str | None = None,
    medical_book_status: str | None = None,
    min_rate: str | None = None,
    eligible_only: bool = True,
    cursor: str | None = None,
    limit: int = 20,
    principal: dict = Depends(require_principal),
) -> dict:
    require_performer(principal)
    person_id = principal_person_id(principal)
    if person_id is None:
        raise api_error(403, "performer_account_not_linked", "Performer account is not linked to person_id")
    now = utcnow()
    explicit_from = starts_at_from is not None
    explicit_to = starts_at_to is not None
    starts_from = _parse_query_datetime(starts_at_from, "starts_at_from") if explicit_from else now
    starts_to = _parse_query_datetime(starts_at_to, "starts_at_to") if explicit_to else now + CATALOG_DEFAULT_RANGE
    if starts_to < starts_from or starts_to - starts_from > CATALOG_MAX_RANGE:
        raise api_error(422, "invalid_period", "starts_at_to must be greater than or equal to starts_at_from and cover at most 31 days")
    if city is not None and len(city) > 100:
        raise api_error(422, "validation_error", "city must be at most 100 characters")
    normalized_country = None
    if country_code is not None:
        normalized_country = country_code.strip().upper()
        if len(normalized_country) != 2 or not normalized_country.isalpha():
            raise api_error(422, "validation_error", "country_code must be an ISO-2 code")
    normalized_client_id = validate_uuid_value(client_id, "client_id") if client_id is not None else None
    if engagement_type is not None and engagement_type not in ENGAGEMENT_TYPES:
        raise api_error(422, "validation_error", "engagement_type must be gph or self_employed")
    if medical_book_status is not None and medical_book_status not in MEDICAL_BOOK_STATUSES:
        raise api_error(422, "validation_error", "medical_book_status must be none, non_food or food")
    min_rate_value = None
    if min_rate is not None:
        try:
            min_rate_value = Decimal(str(min_rate))
        except (InvalidOperation, ValueError, TypeError):
            raise api_error(422, "validation_error", "min_rate must be a decimal") from None
        if not min_rate_value.is_finite():
            raise api_error(422, "validation_error", "min_rate must be a decimal")
    if limit < 1 or limit > 50:
        raise api_error(422, "validation_error", "limit must be between 1 and 50")
    filter_hash = _catalog_filter_hash(
        starts_at_from=utc_iso(starts_from) if explicit_from else None,
        starts_at_to=utc_iso(starts_to) if explicit_to else None,
        city=city,
        country_code=normalized_country,
        client_id=normalized_client_id,
        engagement_type=engagement_type,
        medical_book_status=medical_book_status,
        min_rate=min_rate_value,
        eligible_only=eligible_only,
    )
    cursor_starts_at = None
    cursor_shift_id = None
    if cursor is not None:
        cursor_starts_at, cursor_shift_id = decode_catalog_cursor(cursor, filter_hash)
    performer = storage.get_performer_by_person_id(person_id)
    performer_id = performer["id"] if performer is not None else None
    deadline_hours = storage.get_cancellation_deadline_hours()
    started_at = monotonic()
    rows = storage.list_catalog_shifts(
        starts_at_from=starts_from,
        starts_at_to=starts_to,
        now=now,
        performer=performer,
        performer_id=performer_id,
        city=city,
        country_code=normalized_country,
        client_id=normalized_client_id,
        engagement_type=engagement_type,
        medical_book_status=medical_book_status,
        min_rate=min_rate_value,
        eligible_only=eligible_only,
        cursor_starts_at=cursor_starts_at,
        cursor_shift_id=cursor_shift_id,
        limit=limit,
    )
    metrics.record_catalog_query_duration(monotonic() - started_at)
    has_more = len(rows) > limit
    page_rows = rows[:limit]
    items = [build_catalog_item(row, performer, now, deadline_hours) for row in page_rows]
    if has_more and page_rows and response is not None:
        last = page_rows[-1]
        cursor_value = encode_catalog_cursor(last["starts_at"], str(last["id"]), filter_hash)
        response.headers["X-Next-Cursor"] = cursor_value
    metrics.record_catalog_request("ok")
    logger.info(
        "Catalog listed",
        extra={"person_id": str(person_id), "count": len(items), "request_id": str(uuid4())},
    )
    return {"items": items}


@app.get("/shifts/{shift_id}")
def get_shift_detail(shift_id: str, principal: dict = Depends(require_principal)) -> dict:
    require_performer(principal)
    person_id = principal_person_id(principal)
    if person_id is None:
        raise api_error(403, "performer_account_not_linked", "Performer account is not linked to person_id")
    now = utcnow()
    performer = storage.get_performer_by_person_id(person_id)
    performer_id = performer["id"] if performer is not None else None
    started_at = monotonic()
    row = storage.get_catalog_shift(shift_id, performer_id=performer_id, now=now)
    if row is None:
        metrics.record_catalog_query_duration(monotonic() - started_at)
        raise api_error(404, "shift_not_found", "Shift not found")
    deadline_hours = storage.get_cancellation_deadline_hours()
    assignment = storage.get_shift_assignment_for_performer(shift_id, performer_id)
    metrics.record_catalog_query_duration(monotonic() - started_at)
    status_value = row["status"]
    if status_value == ShiftStatus.SOURCING:
        publish_at = row.get("publish_at")
        if publish_at is None or as_aware(publish_at) > now:
            raise api_error(404, "shift_not_found", "Shift not found")
    elif status_value in SHIFT_OWNER_DETAIL_STATUSES:
        is_owner = performer_id is not None and (
            str(row.get("assigned_performer_id") or "") == str(performer_id)
            or (
                assignment is not None
                and assignment.get("status") in ("assigned", "completed")
                and assignment.get("removed_at") is None
            )
        )
        if not is_owner:
            raise api_error(404, "shift_not_found", "Shift not found")
    else:
        raise api_error(404, "shift_not_found", "Shift not found")
    item = build_catalog_item(row, performer, now, deadline_hours)
    item["description"] = row.get("description")
    item["on_site_contact"] = row.get("on_site_contact")
    item["cancellation_policy"] = {
        "deadline_hours": deadline_hours,
        "allowed_until": utc_iso(as_aware(row["starts_at"]) - timedelta(hours=deadline_hours)),
    }
    item["booking"] = build_booking_summary(assignment, row, deadline_hours)
    metrics.record_catalog_request("ok")
    logger.info(
        "Catalog shift detail",
        extra={"shift_id": str(shift_id), "person_id": str(person_id), "result_count": 1, "request_id": str(uuid4())},
    )
    return item


def _validate_shift_times(
    starts_at: datetime | None,
    ends_at: datetime | None,
) -> tuple[datetime, datetime]:
    if starts_at is None or ends_at is None:
        raise api_error(422, "validation_error", "starts_at and ends_at are required")
    starts = as_aware(starts_at).astimezone(timezone.utc)
    ends = as_aware(ends_at).astimezone(timezone.utc)
    if ends <= starts:
        raise api_error(422, "validation_error", "ends_at must be greater than starts_at")
    return starts, ends


@app.patch("/shifts/{shift_id}")
def patch_shift(shift_id: str, payload: ShiftUpdate, principal: dict = Depends(require_principal)) -> dict:
    require_operator(principal)
    fields = payload.model_fields_set
    try:
        with storage.connection() as connection:
            shift = storage.get_shift(shift_id, for_update=True, connection=connection)
            if shift is None:
                raise api_error(404, "shift_not_found", "Shift not found")
            if shift["status"] not in SHIFT_EDITABLE_STATUSES:
                raise api_error(409, "shift_immutable", "Shift cannot be edited after A30_CHOICE")
            updated = dict(shift)

            if "starts_at" in fields or "ends_at" in fields:
                starts_candidate = as_aware(payload.starts_at) if "starts_at" in fields and payload.starts_at is not None else shift.get("starts_at")
                ends_candidate = as_aware(payload.ends_at) if "ends_at" in fields and payload.ends_at is not None else shift.get("ends_at")
                starts, ends = _validate_shift_times(starts_candidate, ends_candidate)
                ensure_open_reporting_period(starts)
                updated["starts_at"] = starts
                updated["ends_at"] = ends

            if "publish_at" in fields:
                updated["publish_at"] = (
                    as_aware(payload.publish_at).astimezone(timezone.utc) if payload.publish_at is not None else None
                )
            if "required_engagement_type" in fields:
                validate_shift_requirements(payload.required_engagement_type, None)
                updated["required_engagement_type"] = payload.required_engagement_type
            if "required_medical_book_status" in fields:
                validate_shift_requirements(None, payload.required_medical_book_status)
                updated["required_medical_book_status"] = payload.required_medical_book_status

            pay_rate_provided = "pay_rate" in fields
            pay_unit_provided = "pay_unit" in fields
            pay_currency_provided = "pay_currency" in fields
            rate_line_provided = "rate_line_id" in fields
            if payload.rate_line_id is not None and (
                (pay_rate_provided and payload.pay_rate is not None)
                or (pay_unit_provided and payload.pay_unit is not None)
                or (pay_currency_provided and payload.pay_currency is not None)
            ):
                raise api_error(422, "rate_source_conflict", "rate_line_id cannot be combined with explicit pay fields")
            if rate_line_provided and payload.rate_line_id is not None:
                rate_values = resolve_rate_line(payload.rate_line_id, shift["client_id"])
                updated["pay_rate"] = rate_values["pay_rate"]
                updated["pay_currency"] = rate_values["pay_currency"]
                updated["pay_unit"] = rate_values["pay_unit"]
                updated["rate_line_id"] = rate_values["rate_line_id"]
            else:
                if rate_line_provided:
                    updated["rate_line_id"] = None
                if pay_rate_provided:
                    updated["pay_rate"] = (
                        validate_positive_rate(payload.pay_rate) if payload.pay_rate is not None else None
                    )
                if pay_currency_provided:
                    updated["pay_currency"] = validate_pay_currency(payload.pay_currency)
                if pay_unit_provided:
                    updated["pay_unit"] = validate_pay_unit(payload.pay_unit)
                if (pay_rate_provided or pay_currency_provided or pay_unit_provided) and not rate_line_provided:
                    updated["rate_line_id"] = None

            if "description" in fields:
                updated["description"] = payload.description
            if "on_site_contact" in fields:
                updated["on_site_contact"] = payload.on_site_contact

            if updated.get("status") == ShiftStatus.SOURCING and updated.get("pay_rate") is None:
                raise api_error(422, "pay_rate_required", "pay_rate is required for sourcing shift")
            if updated.get("publish_at") is not None and updated.get("pay_rate") is None:
                raise api_error(422, "pay_rate_required", "pay_rate is required to publish shift")
            updated["updated_at"] = utcnow()
            persisted = storage.update_shift(connection, updated)
    except UniqueViolation as exc:
        if exc.diag.constraint_name == "uq_shifts_client_start":
            raise api_error(409, "shift_time_conflict", "Another shift for this client already starts at this time") from None
        raise
    return _serialize_shift_author(persisted)


@app.get("/public/shift-offers/{token}")
def get_public_offer(token: str) -> dict:
    offer, shift, performer = get_offer_context_or_404(token)
    return {
        "offer": _public_offer_response(offer),
        "shift": shift,
        "performer": _public_performer_response(performer),
        **offer_availability(offer, shift),
    }


@app.post("/public/shift-offers/{token}/viewed")
def mark_offer_viewed(token: str) -> dict:
    correlation_id = str(uuid4())
    view = {"id": str(uuid4()), "viewed_at": utcnow(), "ip_address": None, "user_agent": None, "correlation_id": correlation_id}
    try:
        offer, shift = storage.mark_offer_viewed(token_hash(token), view)
    except KeyError:
        raise HTTPException(status_code=404, detail={"code": "offer_token_not_found"}) from None
    availability = offer_availability(offer, shift)
    return {"status": "logged", "offerStatus": offer["status"], "shiftStatus": shift["status"], **availability}


@app.post("/public/shift-offers/{token}/accept")
def accept_offer(token: str) -> dict:
    get_offer_context_or_404(token)
    try:
        result = storage.assign_shift(
            None,
            source="offer",
            token_hash=token_hash(token),
            request_context={"reason": "first accepted wins"},
        )
    except BookingError as exc:
        raise_booking_error(exc)
    accepted_offer = result["offer"]
    assigned_shift = result["shift"]
    emit_shift_status_changed(
        assigned_shift["id"], result["history"]["from_status"], result["history"]["to_status"],
        result["history"]["reason"], result["history"]["correlation_id"],
    )
    return {
        "offer": {"id": accepted_offer["id"], "status": accepted_offer["status"]},
        "assignment": _assignment_response(result["assignment"]),
        "shift": _serialize_shift_author(assigned_shift),
    }


@app.post("/public/shift-offers/{token}/decline")
def decline_offer(token: str) -> dict:
    try:
        offer, shift, changed = storage.decline_offer(token_hash(token))
    except KeyError:
        raise HTTPException(status_code=404, detail={"code": "offer_token_not_found"}) from None
    del changed
    return {"offer": _public_offer_response(offer), "shift": shift}


@app.post("/shifts/{shift_id}/bookings", status_code=status.HTTP_201_CREATED)
def create_booking(
    shift_id: str,
    payload: BookingCreate | None = Body(default=None),
    response: Response = None,  # type: ignore[assignment]
    idempotency_key: str | None = Header(default=None, alias="Idempotency-Key"),
    principal: dict = Depends(require_principal),
) -> dict:
    require_performer(principal)
    person_id = principal_person_id(principal)
    if person_id is None:
        raise api_error(403, "performer_account_not_linked", "Performer account is not linked to person_id")
    booking_payload = payload or BookingCreate()
    try:
        key = validate_idempotency_key(idempotency_key)
        scope = "booking.create"
        request_hash = idempotency_request_hash({
            "scope": scope,
            "person_id": person_id,
            "shift_id": shift_id,
            "body": booking_payload.model_dump(),
        })
        try:
            existing = storage.check_idempotency_existing(scope, key, request_hash, wait_seconds=2.0)
        except BookingError as exc:
            raise_booking_error(exc)
        if existing is not None:
            booking_id = (existing["body"] or {}).get("booking_id")
            if response is not None:
                response.status_code = existing["status_code"]
                if booking_id:
                    response.headers["Location"] = f"/v1/bookings/{booking_id}"
            metrics.record_booking("replay")
            return existing["body"]

        try:
            storage._check_performer_service(person_id)
        except BookingError:
            raise
        if storage.get_performer_by_person_id(person_id) is None:
            raise BookingError(409, "performer_profile_sync_pending", "Performer profile projection is not ready")

        signal_holder: dict[str, Any] = {}

        def operation(connection):
            now = utcnow()
            performer_row = connection.execute(
                "SELECT * FROM performers WHERE person_id = %s AND merged_into_performer_id IS NULL",
                (person_id,),
            ).fetchone()
            if performer_row is None:
                raise BookingError(409, "performer_profile_sync_pending", "Performer profile projection is not ready")
            performer = dict(performer_row)
            result = storage._assign_shift_tx(
                connection,
                shift_id=shift_id,
                performer=performer,
                person_id=int(person_id),
                source="catalog",
                offer_id=None,
                token_hash=None,
                request_context={"reason": "performer_booking"},
                now=now,
            )
            signal_holder["history"] = result["history"]
            body = _build_booking_response(connection, result, performer, now)
            return 201, body

        try:
            idem_result = storage.run_idempotent_tx(scope, key, request_hash, operation)
        except BookingError as exc:
            metrics.record_booking(exc.code)
            raise_booking_error(exc)
        body = idem_result["body"]
        if response is not None:
            response.status_code = idem_result["status_code"]
            response.headers["Location"] = f"/v1/bookings/{body['booking_id']}"
        if not idem_result["replay"] and signal_holder.get("history"):
            history = signal_holder["history"]
            emit_shift_status_changed(
                shift_id, history["from_status"], history["to_status"], history["reason"], history["correlation_id"]
            )
        metrics.record_booking("created" if not idem_result["replay"] else "replay")
        return body
    except HTTPException:
        raise
    except BookingError as exc:
        metrics.record_booking(exc.code)
        raise_booking_error(exc)


@app.post("/bookings/{booking_id}/cancel")
def cancel_booking(
    booking_id: str,
    payload: BookingCancelRequest,
    idempotency_key: str | None = Header(default=None, alias="Idempotency-Key"),
    principal: dict = Depends(require_principal),
) -> dict:
    require_performer(principal)
    person_id = principal_person_id(principal)
    if person_id is None:
        raise api_error(403, "performer_account_not_linked", "Performer account is not linked to person_id")
    try:
        key = validate_idempotency_key(idempotency_key)
        scope = "booking.cancel"
        request_hash = idempotency_request_hash({
            "scope": scope,
            "person_id": person_id,
            "booking_id": booking_id,
            "body": payload.model_dump(),
        })
        try:
            existing = storage.check_idempotency_existing(scope, key, request_hash, wait_seconds=2.0)
        except BookingError as exc:
            raise_booking_error(exc)
        if existing is not None:
            metrics.record_booking_cancel(bool((existing["body"] or {}).get("rating_impact", {}).get("late_cancellation")))
            return existing["body"]

        signal_holder: dict[str, Any] = {}

        def operation(connection):
            now = utcnow()
            performer_row = connection.execute(
                "SELECT * FROM performers WHERE person_id = %s AND merged_into_performer_id IS NULL",
                (person_id,),
            ).fetchone()
            if performer_row is None:
                raise BookingError(404, "booking_not_found", "Booking not found")
            result = storage.cancel_booking_tx(
                connection,
                assignment_id=booking_id,
                performer_id=str(performer_row["id"]),
                reason_code=payload.reason_code,
                comment=payload.comment,
                now=now,
            )
            signal_holder["history"] = result["history"]
            body = {
                "booking_id": str(result["assignment"]["id"]),
                "status": "cancelled",
                "cancelled_at": utc_iso(as_aware(result["cancelled_at"])),
                "reason_code": result["reason_code"],
                "cancelled_by": result["cancelled_by"],
                "shift": {
                    "shift_id": str(result["shift"]["id"]),
                    "status": result["shift"]["status"],
                },
                "rating_impact": result["rating_impact"],
            }
            return 200, body

        try:
            idem_result = storage.run_idempotent_tx(scope, key, request_hash, operation)
        except BookingError as exc:
            raise_booking_error(exc)
        if not idem_result["replay"] and signal_holder.get("history"):
            history = signal_holder["history"]
            emit_shift_status_changed(
                str(history["shift_id"]),
                history["from_status"],
                history["to_status"],
                history["reason"],
                history["correlation_id"],
            )
        return idem_result["body"]
    except HTTPException:
        raise
    except BookingError as exc:
        raise_booking_error(exc)


@app.get("/bookings")
def list_bookings(
    response: Response = None,  # type: ignore[assignment]
    status: list[str] | None = Query(default=None),
    starts_at_from: str | None = None,
    starts_at_to: str | None = None,
    cursor: str | None = None,
    limit: str | int | None = "20",
    order: str = "desc",
    principal: dict = Depends(require_principal),
) -> dict:
    require_performer(principal)
    person_id = principal_person_id(principal)
    if person_id is None:
        raise api_error(403, "performer_role_required", "A performer role is required")
    statuses = _normalize_booking_statuses(status)
    if order not in {"asc", "desc"}:
        raise api_error(422, "validation_error", "order must be asc or desc")
    try:
        limit_value = int(str(limit if limit is not None else "20").strip())
    except (TypeError, ValueError):
        raise api_error(422, "validation_error", "limit must be an integer from 1 to 50") from None
    if limit_value < 1 or limit_value > 50:
        raise api_error(422, "validation_error", "limit must be an integer from 1 to 50")
    starts_from = _parse_booking_datetime(starts_at_from, "starts_at_from")
    starts_to = _parse_booking_datetime(starts_at_to, "starts_at_to")
    if starts_from is not None and starts_to is not None:
        if starts_to < starts_from:
            raise api_error(422, "invalid_period", "starts_at_to must be greater than or equal to starts_at_from")
        if starts_to - starts_from > timedelta(days=settings.booking_history_max_range_days):
            raise api_error(
                422,
                "invalid_period",
                f"starts_at_to must not exceed {settings.booking_history_max_range_days} days from starts_at_from",
            )
    filter_hash = _booking_filter_hash(
        person_id=int(person_id),
        statuses=statuses,
        starts_at_from=starts_from,
        starts_at_to=starts_to,
        order=order,
    )
    cursor_starts_at = None
    cursor_assignment_id = None
    if cursor is not None:
        cursor_starts_at, cursor_assignment_id = decode_booking_cursor(cursor, filter_hash, order)
    rows = storage.list_booking_history(
        person_id=int(person_id),
        statuses=statuses or None,
        starts_at_from=starts_from,
        starts_at_to=starts_to,
        cursor_starts_at=cursor_starts_at,
        cursor_assignment_id=cursor_assignment_id,
        order=order,
        limit=limit_value,
    )
    has_more = len(rows) > limit_value
    page_rows = rows[:limit_value]
    if has_more and page_rows and response is not None:
        last = page_rows[-1]
        response.headers["X-Next-Cursor"] = encode_booking_cursor(
            last["starts_at"], str(last["assignment_id"]), order, filter_hash
        )
    items = [_serialize_booking_history_item(row) for row in page_rows]
    metrics.record_booking_history_request("ok")
    logger.info(
        "Booking history listed",
        extra={"result": "ok", "count": len(items), "assignment_id": None, "shift_id": None, "event_id": None},
    )
    return {"items": items}


@app.get("/bookings/{booking_id}")
def get_booking(
    booking_id: str,
    principal: dict = Depends(require_principal),
) -> dict:
    require_performer(principal)
    person_id = principal_person_id(principal)
    if person_id is None:
        raise api_error(403, "performer_role_required", "A performer role is required")
    try:
        UUID(str(booking_id))
    except (ValueError, TypeError, AttributeError):
        raise api_error(404, "booking_not_found", "Booking not found") from None
    row = storage.get_booking_history_item(person_id=int(person_id), booking_id=str(booking_id))
    if row is None:
        raise api_error(404, "booking_not_found", "Booking not found")
    body = _serialize_booking_history_item(row)
    events = storage.get_booking_events(str(booking_id))
    body["shift"] = {
        "shift_id": str(row["shift_id"]),
        "status": row.get("shift_status"),
        "starts_at": utc_iso(as_aware(row["starts_at"])),
        "ends_at": utc_iso(as_aware(row["ends_at"])),
        "timezone": row.get("timezone") or CATALOG_DEFAULT_TIMEZONE,
        "description": row.get("description"),
        "on_site_contact": row.get("on_site_contact"),
    }
    body["events"] = [
        {
            "type": event["type"],
            "occurred_at": utc_iso(as_aware(event["occurred_at"])),
            "metadata": event.get("metadata") or {},
        }
        for event in events
    ]
    metrics.record_booking_history_request("ok")
    logger.info(
        "Booking history detail returned",
        extra={
            "assignment_id": str(booking_id),
            "shift_id": str(row["shift_id"]),
            "event_id": None,
            "result": "ok",
        },
    )
    return body


@app.post("/shifts/{shift_id}/absence-decisions")
def absence_decision(
    shift_id: str,
    payload: AbsenceDecisionRequest,
    principal: dict = Depends(require_principal),
) -> dict:
    require_operator(principal)
    roles = set(principal.get("roles") or [])
    if not roles.intersection({"administrator", "manager"}):
        raise api_error(403, "operator_role_required", "Only administrator or manager can decide absence")
    try:
        with storage.connection() as connection:
            result = storage.absence_decision_tx(
                connection,
                shift_id=shift_id,
                decision=payload.decision,
                comment=payload.comment,
                decided_by_user_id=principal.get("user_id"),
                now=utcnow(),
            )
    except BookingError as exc:
        raise_booking_error(exc)
    return {
        "decision": result["decision"],
        "verification_required": bool(result["verification_required"]),
    }


@app.post("/shifts/{shift_id}/outcome-corrections")
def outcome_correction(
    shift_id: str,
    payload: OutcomeCorrectionRequest,
    principal: dict = Depends(require_principal),
) -> dict:
    require_operator(principal)
    roles = set(principal.get("roles") or [])
    if "administrator" not in roles:
        raise api_error(403, "administrator_role_required", "Only administrator can correct shift outcome")
    try:
        with storage.connection() as connection:
            result = storage.outcome_correction_tx(
                connection,
                shift_id=shift_id,
                close_reason=payload.close_reason,
                failure_reason=payload.failure_reason,
                reason=payload.reason,
                corrected_by_user_id=principal.get("user_id"),
                now=utcnow(),
            )
    except BookingError as exc:
        raise_booking_error(exc)
    return {
        "shift_id": shift_id,
        "revision": result["revision"],
        "outcome_revision": result["revision"],
        "rating_effect": result["rating_effect"],
        "previous_rating_effect": result["previous_rating_effect"],
        "verification_required": result["verification_required"],
        "shift": _serialize_shift_author(result["shift"]),
    }


@app.get("/internal/offers/{offer_id}/delivery-link")
def offer_delivery_link(
    offer_id: str,
    _principal: dict = Depends(require_oms4_delivery_token),
) -> dict:
    try:
        result = storage.get_delivery_link(offer_id, utcnow())
    except BookingError as exc:
        raise_booking_error(exc)
    logger.info("Offer delivery link issued", extra={"offer_id": offer_id})
    return result


@app.post("/timesheets")
def create_timesheet(payload: TimesheetCreate, principal: dict = Depends(require_principal)) -> dict:
    require_operator(principal)
    if storage.get_shift(payload.shift_id) is None:
        raise HTTPException(status_code=404, detail="Shift not found")
    if storage.get_performer(payload.performer_id) is None:
        raise HTTPException(status_code=404, detail="Performer not found")
    item = {"id": str(uuid4()), **payload.model_dump(), "status": "submitted", "created_at": utcnow()}
    item = storage.create_timesheet(item)
    emit("operations.timesheet.submitted", item)
    return item


@app.get("/internal/shifts", response_model=list[InternalShiftRead])
def list_internal_shifts(
    starts_at_from: datetime = Query(alias="startsAtFrom"),
    starts_at_to: datetime = Query(alias="startsAtTo"),
    _internal: None = Depends(require_internal_token),
) -> list[dict]:
    starts_at_from = as_aware(starts_at_from).astimezone(timezone.utc)
    starts_at_to = as_aware(starts_at_to).astimezone(timezone.utc)
    if starts_at_to < starts_at_from:
        logger.warning("Invalid internal shifts period", extra={"startsAtFrom": utc_iso(starts_at_from), "startsAtTo": utc_iso(starts_at_to), "error_code": "invalid_period"})
        raise HTTPException(status_code=422, detail={"code": "invalid_period", "message": "startsAtTo must be greater than or equal to startsAtFrom"})
    if starts_at_to - starts_at_from > timedelta(days=366):
        logger.warning("Internal shifts period is too large", extra={"startsAtFrom": utc_iso(starts_at_from), "startsAtTo": utc_iso(starts_at_to), "error_code": "period_too_large"})
        raise HTTPException(status_code=422, detail={"code": "period_too_large", "message": "Period must not exceed 366 calendar days"})

    result = storage.list_shifts(starts_at_from, starts_at_to)
    logger.info("Listed internal shifts", extra={"startsAtFrom": utc_iso(starts_at_from), "startsAtTo": utc_iso(starts_at_to), "count": len(result)})
    return result


@app.post("/internal/shifts/auto-close-unfilled")
def auto_close_unfilled_shifts(_internal: None = Depends(require_internal_token)) -> dict:
    closed, events = storage.auto_close_unfilled(utcnow())
    for event in events:
        shift = event["shift"]
        history = event["history"]
        emit_shift_status_changed(shift["id"], history["from_status"], history["to_status"], history["reason"], history["correlation_id"])
        emit("operations.shift.closed", {"shiftId": shift["id"], "closeReason": shift["close_reason"], "failureReason": shift["failure_reason"], "autoClosed": True})
    return {"closed": closed, "count": len(closed)}


@app.get("/external/assignment-stats")
def external_assignment_stats(principal: dict = Depends(require_principal)) -> dict:
    roles = set(principal.get("roles") or [])
    if "external_user" not in roles:
        raise HTTPException(status_code=403, detail={"code": "external_user_scope_required", "message": "An external_user role is required"})
    organization_id = principal.get("organization_id")
    if not organization_id:
        raise HTTPException(status_code=403, detail={"code": "external_user_scope_required", "message": "No organization scope on token"})
    stats = storage.assignment_stats(organization_id)
    stats["generated_at"] = utc_iso(utcnow())
    return stats


@app.get("/operations/summary")
def summary(principal: dict = Depends(require_principal)) -> dict:
    require_operator(principal)
    return storage.summary()


@app.post("/operations/rate-cards", status_code=status.HTTP_201_CREATED)
def create_rate_card(payload: RateCardCreate, principal: dict = Depends(require_principal)) -> dict:
    require_operator(principal)
    if storage.get_client(payload.client_id) is None:
        raise api_error(404, "client_not_found", "Client not found")
    if payload.valid_to is not None and payload.valid_to < payload.valid_from:
        raise api_error(422, "validation_error", "valid_to must be greater than or equal to valid_from")
    now = utcnow()
    card = storage.create_rate_card(
        {
            "id": str(uuid4()),
            "client_id": payload.client_id,
            "name": payload.name,
            "valid_from": payload.valid_from,
            "valid_to": payload.valid_to,
            "created_at": now,
            "updated_at": now,
        }
    )
    metrics.record_rate_card_change("create")
    return serialize_rate_card(card)


@app.patch("/operations/rate-cards/{card_id}")
def patch_rate_card(card_id: str, payload: RateCardUpdate, principal: dict = Depends(require_principal)) -> dict:
    require_operator(principal)
    normalized_card_id = validate_uuid_value(card_id, "card_id")
    existing = storage.get_rate_card(normalized_card_id) if normalized_card_id else None
    if existing is None:
        raise api_error(404, "rate_card_not_found", "Rate card not found")
    fields = payload.model_fields_set
    changes: dict[str, Any] = {"updated_at": utcnow()}
    if "name" in fields:
        if payload.name is None:
            raise api_error(422, "validation_error", "name must not be empty")
        changes["name"] = payload.name
    if "valid_from" in fields:
        if payload.valid_from is None:
            raise api_error(422, "validation_error", "valid_from is required")
        changes["valid_from"] = payload.valid_from
    if "valid_to" in fields:
        changes["valid_to"] = payload.valid_to
    if "status" in fields:
        if payload.status not in {"active", "archived"}:
            raise api_error(422, "validation_error", "status must be active or archived")
        changes["status"] = payload.status
    resulting_from = changes.get("valid_from", existing["valid_from"])
    resulting_to = changes.get("valid_to", existing.get("valid_to"))
    if resulting_to is not None and resulting_to < resulting_from:
        raise api_error(422, "validation_error", "valid_to must be greater than or equal to valid_from")
    try:
        card = storage.update_rate_card(normalized_card_id, changes)
    except ActiveRateCardExistsError:
        raise api_error(409, "active_rate_card_exists", "Client already has an active rate card") from None
    if card is None:
        raise api_error(404, "rate_card_not_found", "Rate card not found")
    metrics.record_rate_card_change("update")
    return serialize_rate_card(card)


@app.put("/operations/rate-cards/{card_id}/lines")
def put_rate_card_line(card_id: str, payload: RateLineUpsert, principal: dict = Depends(require_principal)) -> dict:
    require_operator(principal)
    normalized_card_id = validate_uuid_value(card_id, "card_id")
    if payload.engagement_type not in ENGAGEMENT_TYPES:
        raise api_error(422, "validation_error", "engagement_type must be gph or self_employed")
    if payload.pay_unit not in PAY_UNITS:
        raise api_error(422, "validation_error", "pay_unit must be shift or hour")
    pay_rate = validate_positive_rate(payload.pay_rate)
    try:
        line = storage.upsert_rate_line(
            normalized_card_id,
            {
                "id": str(uuid4()),
                "engagement_type": payload.engagement_type,
                "pay_unit": payload.pay_unit,
                "pay_rate": pay_rate,
            },
        )
    except RateCardNotFoundError:
        raise api_error(404, "rate_card_not_found", "Rate card not found") from None
    except RateCardArchivedError:
        raise api_error(409, "rate_card_archived", "Rate card is archived") from None
    metrics.record_rate_card_change("lines")
    return serialize_rate_line(line)


@app.patch("/operations/settings")
def patch_operations_settings(
    payload: dict[str, Any] = Body(...),
    principal: dict = Depends(require_principal),
) -> dict:
    require_operator(principal)
    if not isinstance(payload, dict) or set(payload.keys()) != {"cancellation_deadline_hours"}:
        raise api_error(422, "invalid_setting", "Body must contain only cancellation_deadline_hours")
    value = payload.get("cancellation_deadline_hours")
    if isinstance(value, bool) or not isinstance(value, int) or value < 1 or value > 720:
        raise api_error(422, "invalid_setting", "cancellation_deadline_hours must be an integer from 1 to 720")
    storage.set_setting("cancellation_deadline_hours", value, principal.get("user_id"))
    metrics.record_settings_update()
    return {"cancellation_deadline_hours": value}
