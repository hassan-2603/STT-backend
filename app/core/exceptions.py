class AppError(Exception):
    """Base application exception."""

    def __init__(self, message: str, status_code: int = 400, code: str = "app_error") -> None:
        super().__init__(message)
        self.message = message
        self.status_code = status_code
        self.code = code


class BrokerNotConnectedError(AppError):
    def __init__(self, message: str = "Broker is not connected.") -> None:
        super().__init__(message, status_code=503, code="broker_not_connected")


class LiveTradingDisabledError(AppError):
    def __init__(self, message: str = "Live trading is disabled.") -> None:
        super().__init__(message, status_code=403, code="live_trading_disabled")


class ExecutionDisabledError(AppError):
    def __init__(
        self,
        message: str = "Order execution is blocked because READ_ONLY_MODE is enabled.",
    ) -> None:
        super().__init__(message, status_code=403, code="execution_disabled")


class BrokerAuthError(AppError):
    def __init__(self, message: str = "Zebu MYNT authentication failed.") -> None:
        super().__init__(message, status_code=401, code="broker_auth_failed")
