"""Service errors, translated into HTTP responses by app.main."""


class NotFoundError(Exception):
    """404"""


class BusinessRuleError(Exception):
    """400"""


class ConflictError(Exception):
    """409"""
