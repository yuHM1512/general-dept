from __future__ import annotations

from pydantic_settings import BaseSettings, SettingsConfigDict
from pydantic import field_validator


class Settings(BaseSettings):
    model_config = SettingsConfigDict(env_file=".env", env_file_encoding="utf-8", extra="ignore")

    app_name: str = "rcp-salary-audit"
    app_env: str = "dev"
    log_level: str = "INFO"

    host: str = "127.0.0.1"
    port: int = 8012

    session_secret: str = "change-me-in-env"

    database_url: str
    db_connect_timeout: int = 5

    target_salary_vnd: int = 5_600_000
    wage_threshold: int = 220_000
    avg_salary_database_url: str | None = None

    # ---- Đối chiếu sản lượng chuyền treo vs Bravo8 ----
    # Key app chuyền treo các XN gửi kèm header X-API-Key khi đẩy sản lượng. Trống = tắt nhận.
    hanging_output_api_key: str | None = None
    # APP_UNIT của app chuyền treo -> xn_quydoi trong cm_daily
    hanging_unit_map: str = "XN1-V1:U1,XN2:U2,XN3:U3"
    # Đơn vị (general_employees.don_vi) được xem đối chiếu của mọi XN, ngoài role admin. CSV.
    output_compare_full_access_units: str = "P.TH"
    preview_max_rows: int = 20_000
    create_tables_on_startup: bool = False
    allow_local_ingest: bool = False
    default_excel_path: str | None = None

    # ---- Module Khảo sát ----
    survey_sheet_id: str = "1Z8ExrzP0m30g0_HD4XNKswNnFBunqVlxMvBDPNj5iaI"
    survey_data_tab: str = "3. DATA"
    survey_credentials_path: str = "credentials_m29.json"

    # Sổ lao động nữ có thai + sổ con nhỏ dưới 12 tháng (gộp theo mã nhân viên)
    ldnt_sheet_id: str = ""
    ldnt_con_sheet_id: str = ""
    ldnt_credentials_path: str = "credentials_m29.json"

    # ---- Email nhắc HĐKP ----
    audit_reminder_enabled: bool = False
    audit_reminder_frequency: str = "daily"
    audit_reminder_weekday: int = 0
    audit_reminder_time: str = "08:00"
    audit_reminder_timezone: str = "Asia/Bangkok"
    audit_reminder_poll_seconds: int = 60
    audit_reminder_base_url: str = "http://localhost:8012"
    audit_reminder_cc: str = ""
    smtp_host: str = "smtp.gmail.com"
    smtp_port: int = 587
    smtp_username: str = ""
    smtp_password: str = ""
    smtp_from_email: str = ""
    smtp_from_name: str = "Hệ thống Đánh giá nội bộ"
    smtp_use_tls: bool = True
    smtp_use_ssl: bool = False

    @field_validator("database_url", mode="before")
    @classmethod
    def _normalize_database_url(cls, value: object) -> str:
        url = str(value or "").strip()
        if not url:
            return url

        # Prefer psycopg (v3) driver.
        if url.startswith("postgres://"):
            url = "postgresql://" + url[len("postgres://") :]
        if url.startswith("postgresql://"):
            url = "postgresql+psycopg://" + url[len("postgresql://") :]
        url = url.replace("postgresql+psycopg2://", "postgresql+psycopg://")
        return url


settings = Settings()  # type: ignore[call-arg]
