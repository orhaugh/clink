"""Exact decimal arithmetic for sums and cells.

Python's default decimal context keeps 28 significant digits and rounds what
is past them without a sign. A reference must not: a DECIMAL(38, s) column
holds 38, and a sum of such values more. Everything this library adds or
rescales goes through the context here, which keeps far more digits than any
column has and raises rather than round. A reference that negates or adds
values of its own does it with `negate` and `add` for the same reason: `-d`
and `a + b` on Decimal values round at the current context's precision.
"""

import decimal
from decimal import Decimal

_CONTEXT = decimal.Context(prec=2000, rounding=decimal.ROUND_HALF_EVEN, Emin=-999999,
                           Emax=999999, capitals=1, clamp=0, flags=[],
                           traps=[decimal.Inexact, decimal.InvalidOperation, decimal.Overflow,
                                  decimal.DivisionByZero])


class NotExact(ArithmeticError):
    """A result this arithmetic could not hold exactly."""


def add(a, b):
    """a + b, exactly: of two ints an int, otherwise a Decimal."""
    if not isinstance(a, Decimal) and not isinstance(b, Decimal):
        return a + b
    try:
        return _CONTEXT.add(Decimal(a), Decimal(b))
    except decimal.DecimalException as e:
        raise NotExact("%s + %s is not exact: %s" % (a, b, type(e).__name__)) from e


def negate(value):
    """-value, exactly. Python's own unary minus rounds a Decimal to the
    current context's precision, as its addition does."""
    return value.copy_negate() if isinstance(value, Decimal) else -value


def scaleb(value, places):
    """value * 10**places, exactly."""
    try:
        return _CONTEXT.scaleb(Decimal(value), places)
    except decimal.DecimalException as e:
        raise NotExact("%s scaled by 10**%d is not exact: %s" % (value, places,
                                                                  type(e).__name__)) from e


def unscaled(value, scale):
    """The integer value * 10**scale, or None when it is not a whole number."""
    shifted = scaleb(value, scale)
    if shifted != shifted.to_integral_value():
        return None
    return int(shifted)


def text(unscaled_value, scale):
    """The decimal unscaled_value / 10**scale as plain text, every digit kept:
    by integer arithmetic, so that no decimal context can round it."""
    if scale < 0:
        raise NotExact("a scale of %d" % scale)
    digits = str(abs(unscaled_value))
    if scale:
        digits = digits.rjust(scale + 1, "0")
        digits = digits[:-scale] + "." + digits[-scale:]
    return ("-" if unscaled_value < 0 else "") + digits
