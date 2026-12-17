from pydantic import Field, field_validator
from pydantic_settings import BaseSettings


class Settings(BaseSettings):
    service_name: str = "OMS5"
    app_env: str = "dev"
    root_path: str = ""
    kafka_bootstrap_servers: str = "kafka.oms.svc.cluster.local:9092"
    oms1_auth_base_url: str = "http://oms1.oms.svc.cluster.local"
    oms1_jwks_url: str = ""
    oms2_internal_base_url: str = "http://oms2.oms.svc.cluster.local"
    oms2_request_timeout_seconds: float = 2.0
    oms2_booking_cache_ttl_seconds: float = 5.0
    jwt_issuer: str = "urn:it-spectr:oms1"
    jwt_audience: str = "oms-api"
    jwt_leeway_seconds: int = 30
    jwks_cache_ttl_seconds: int = 300
    jwks_timeout_seconds: float = 5.0
    service_client_id: str = "OMS5"
    service_client_secret: str = ""
    oms2_service_secret: str = ""
    oms5_internal_service_secret: str = ""
    database_url: str = "postgresql://oms5:oms5@oms5-postgres:5432/oms5"
    enable_funnel_outbox: str = "true"
    funnel_outbox_batch_size: int = 100
    funnel_outbox_poll_interval: float = 1.0
    outbox_batch_size: int = 100
    outbox_max_attempts: int = 10
    outbox_poll_interval: float = 1.0
    offer_url_encryption_key: str = ""
    offer_url_encryption_key_previous: str = ""
    offer_url_retention_days: int = 7
    offer_link_base_url: str = "https://api.oms.test"
    rating_projection_group_id: str = Field(default="oms5.rating-projection", min_length=1)
    person_consumer_max_attempts: int = Field(default=5, ge=1)
    offer_sweep_interval_seconds: float = Field(default=60.0, gt=0)
    offer_sweep_batch_size: int = Field(default=100, ge=1)
    booking_history_max_range_days: int = Field(default=366, ge=1)

    @field_validator("rating_projection_group_id")
    @classmethod
    def validate_rating_group_id(cls, value: str) -> str:
        normalized = value.strip()
        if not normalized:
            raise ValueError("RATING_PROJECTION_GROUP_ID must not be empty")
        return normalized


settings = Settings()
