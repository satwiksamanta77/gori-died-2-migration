"""Deploy layer for the fixed Gori died copy engine.

Nothing here connects to Telegram at import time; telethon itself is
imported lazily inside the adapter factory/connect paths only.
"""
from .telethon_adapter import (MissingEnvError, TelethonTransport,
                               extract_message_fields, force_dc_port_80,
                               message_to_dest, message_to_source,
                               normalize_chat_id)

__all__ = ["TelethonTransport", "MissingEnvError", "force_dc_port_80",
           "extract_message_fields", "message_to_source", "message_to_dest",
           "normalize_chat_id"]
