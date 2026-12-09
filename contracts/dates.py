"""Parse basic and extended ISO calendar dates consistently across Python versions."""
from datetime import date


def calendar_date(value):
    if len(value) == 8 and value.isascii() and value.isdigit():
        value = f'{value[:4]}-{value[4:6]}-{value[6:]}'
    return date.fromisoformat(value)
