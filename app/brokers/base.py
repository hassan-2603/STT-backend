from abc import ABC, abstractmethod
from datetime import date
from typing import Any, Callable, Coroutine


class BrokerAdapter(ABC):
    """Broker-agnostic interface isolating broker-specific integration logic."""

    @abstractmethod
    def get_oauth_login_url(self, state: str) -> str:
        """Build the interactive OAuth login URL."""

    @abstractmethod
    async def exchange_code_for_token(self, code: str) -> dict[str, Any]:
        """Exchange OAuth authorization code for an authenticated broker session."""

    @abstractmethod
    async def is_connected(self) -> bool:
        """Return whether an active authenticated broker session exists."""

    @abstractmethod
    async def get_expiries(self, underlying: str) -> list[date]:
        """Discover actual exchange expiries for an underlying index."""

    @abstractmethod
    async def get_option_chain(self, underlying: str, expiry: date, spot_price: float) -> list[dict[str, Any]]:
        """Retrieve option contract metadata (tokens, strikes, lot size) around ATM."""

    @abstractmethod
    async def get_quote(self, exchange: str, token: str) -> dict[str, Any]:
        """Retrieve live quote / LTP for a specific exchange instrument token."""

    @abstractmethod
    async def start_stream(
        self,
        on_tick: Callable[[dict[str, Any]], Coroutine[Any, Any, None]],
    ) -> None:
        """Connect broker market-data WebSocket."""

    @abstractmethod
    async def subscribe(self, tokens: list[str]) -> None:
        """Subscribe to live market data for exchange|token identifiers."""

    @abstractmethod
    async def unsubscribe(self, tokens: list[str]) -> None:
        """Unsubscribe from live market data."""

    @abstractmethod
    async def place_order(self, order_params: dict[str, Any]) -> dict[str, Any]:
        """Place a live order with the broker."""

    @abstractmethod
    async def modify_order(self, broker_order_id: str, params: dict[str, Any]) -> dict[str, Any]:
        """Modify an existing live order where supported."""

    @abstractmethod
    async def cancel_order(self, broker_order_id: str) -> dict[str, Any]:
        """Cancel a pending live order."""

    @abstractmethod
    async def get_order_book(self) -> list[dict[str, Any]]:
        """Fetch current broker order book for status reconciliation."""

    @abstractmethod
    async def get_positions(self) -> list[dict[str, Any]]:
        """Fetch live broker positions."""
