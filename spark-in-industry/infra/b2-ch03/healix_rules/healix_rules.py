"""Healix appointment rules, packaged as a wheel for the Book 2 labs."""
__version__ = "1.0.0"

STATUSES = ("attended", "booked", "cancelled", "did_not_attend", "rescheduled")


def dna_rate_pct(attended, did_not_attend):
    """Did-not-attend rate as a percentage with one decimal, or None when nobody was expected."""
    expected = attended + did_not_attend
    if expected == 0:
        return None
    return round(100 * did_not_attend / expected + 1e-9, 1)
