"""Project-specific exceptions."""


class NYC311Error(Exception):
    """Base exception for expected pipeline failures."""


class SocrataError(NYC311Error):
    """The Socrata API could not be read reliably."""


class SchemaError(NYC311Error):
    """The source schema no longer matches the pinned contract."""


class ValidationError(NYC311Error):
    """A batch failed critical data-quality checks."""


class IngestError(NYC311Error):
    """The ingestion window could not produce usable data."""


class CheckpointError(NYC311Error):
    """Checkpoint or run-history state is missing, invalid, or incompatible."""
