from typing import Optional

from cryptography.fernet import Fernet, InvalidToken


class SecretVault:
    """Encrypts and decrypts broker credentials/tokens at rest."""

    def __init__(self, key: Optional[str] = None) -> None:
        raw_key = key.encode("utf-8") if key else Fernet.generate_key()
        self._fernet = Fernet(raw_key)

    def encrypt(self, plaintext: str) -> str:
        return self._fernet.encrypt(plaintext.encode("utf-8")).decode("utf-8")

    def decrypt(self, ciphertext: str) -> str:
        try:
            return self._fernet.decrypt(ciphertext.encode("utf-8")).decode("utf-8")
        except InvalidToken as exc:
            raise ValueError("Failed to decrypt stored secret; check APP_ENCRYPTION_KEY.") from exc


_cached_vault: Optional[SecretVault] = None
_cached_vault_key: Optional[str] = None


def get_secret_vault(configured_key: str = "") -> SecretVault:
    """Return a consistent SecretVault instance for the active encryption key."""
    global _cached_vault, _cached_vault_key
    normalized = configured_key.strip()
    if _cached_vault is None or _cached_vault_key != normalized:
        _cached_vault = SecretVault(normalized or None)
        _cached_vault_key = normalized
    return _cached_vault
