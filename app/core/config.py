from functools import lru_cache
from pathlib import Path
from typing import List

from pydantic import Field
from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    model_config = SettingsConfigDict(
        env_file=".env",
        env_file_encoding="utf-8",
        extra="ignore",
    )

    app_env: str = Field(default="development")
    app_host: str = Field(default="0.0.0.0")
    app_port: int = Field(default=8000)
    log_level: str = Field(default="INFO")
    app_encryption_key: str = Field(default="")

    database_url: str = Field(default="sqlite+aiosqlite:///./data/scanner.db")
    cors_origins: str = Field(default="http://localhost:5173,http://127.0.0.1:5173")

    # Safety lock: strictly blocks all broker order execution in read-only mode
    read_only_mode: bool = Field(default=True)

    # Dual-source market data mode: "auto" | "public" | "zebu"
    data_source_mode: str = Field(default="auto")
    public_poll_interval_sec: float = Field(default=2.0, ge=1.0, le=60.0)

    # Zebu MYNT configuration (never exposed to frontend)
    zebu_base_url: str = Field(default="https://go.mynt.in/NorenWClientTP")
    zebu_ws_url: str = Field(default="wss://go.mynt.in/NorenWSTP/")
    zebu_symbol_master_base_url: str = Field(default="https://api.shoonya.com")
    zebu_client_id: str = Field(default="")
    zebu_client_secret: str = Field(default="")
    zebu_redirect_uri: str = Field(default="http://localhost:8000/api/v1/auth/zebu/callback")
    zebu_user_id: str = Field(default="")
    zebu_vendor_code: str = Field(default="")
    zebu_api_secret: str = Field(default="")
    zebu_totp_secret: str = Field(default="")
    zebu_imei: str = Field(default="abc1234")
    scanner_strike_range: int = Field(default=15, ge=1, le=40)

    # Trading & risk guardrails (SEBI < 10 orders/sec + max lots cap)
    default_trading_mode: str = Field(default="PAPER")
    max_order_lots: int = Field(default=20, ge=1)
    max_orders_per_second: float = Field(default=9.0, gt=0.0, lt=10.0)
    risk_max_lots_per_order: int = Field(default=20, ge=1)
    risk_max_open_positions: int = Field(default=10, ge=1)
    risk_max_daily_loss: float = Field(default=50000.0, ge=0.0)

    # Optional static-IP HTTP/HTTPS proxy for Zebu order egress
    http_proxy: str = Field(default="")
    https_proxy: str = Field(default="")

    @property
    def cors_origin_list(self) -> List[str]:
        return [o.strip() for o in self.cors_origins.split(",") if o.strip()]

    def ensure_data_dir(self) -> None:
        if self.database_url.startswith("sqlite"):
            raw_path = self.database_url.split("///")[-1]
            db_path = Path(raw_path)
            if db_path.parent and str(db_path.parent) not in ("", "."):
                db_path.parent.mkdir(parents=True, exist_ok=True)


@lru_cache
def get_settings() -> Settings:
    return Settings()
