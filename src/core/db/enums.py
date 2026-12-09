from enum import StrEnum

TERMINAL_INVESTIGATION_STATUSES = frozenset(
    {"completed", "inconclusive", "failed", "timed_out", "canceled"}
)


class TimelineMilestone(StrEnum):
    INCIDENT_CREATED = "incident.created"
    INCIDENT_UPDATED = "incident.updated"
    INCIDENT_RESOLVED = "incident.resolved"
    INCIDENT_REOPENED = "incident.reopened"
    INVESTIGATION_CREATED = "investigation.created"
    INVESTIGATION_FINISHED = "investigation.finished"
    REVIEW_CREATED = "review.created"
