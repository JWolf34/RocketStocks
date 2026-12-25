"""The Triggers a member sees, by the name they read."""

from rs_domain import POPULARITY_SURGE, VOLUME_SURGE

# Every Trigger with the name members see: in the Alert's title, in `/pings` and in `/setup roles`.
TRIGGER_LABELS = {POPULARITY_SURGE: "Popularity surge", VOLUME_SURGE: "Volume surge"}
# The letter that marks each one's past hits in a Report.
TRIGGER_LETTERS = {POPULARITY_SURGE: "P", VOLUME_SURGE: "V"}
# How soon each one's job next runs, as `/setup posting` says it.
NEXT_RUN = {POPULARITY_SURGE: "within half an hour", VOLUME_SURGE: "within a minute"}
