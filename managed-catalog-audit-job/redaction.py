import re

SENSITIVE_NAME_PARTS = ("password", "token", "secret", "key")

_USERINFO = re.compile(r"(?P<scheme>[A-Za-z][A-Za-z0-9+.-]*://)[^/\s?#@]*@")
_QUERY = re.compile(r"(?P<base>[A-Za-z][A-Za-z0-9+.-]*://[^\s?#'\"]*)[?#][^\s'\"]*")


def sanitize_uri(text):
    """Remove userinfo, query strings and fragments from any URI inside the text."""
    if not isinstance(text, str) or "://" not in text:
        return text

    text = _USERINFO.sub(r"\g<scheme>", text)

    return _QUERY.sub(r"\g<base>", text)


def is_masked(value) -> bool:
    return isinstance(value, str) and value != "" and set(value) == {"*"}


def credential_state(value) -> str | None:
    if value is None:
        return None

    if value == "":
        return "empty"

    if is_masked(value):
        return "masked"

    return "set"


def is_sensitive_column(name: str) -> bool:
    lowered = name.lower()

    return any(part in lowered for part in SENSITIVE_NAME_PARTS)
