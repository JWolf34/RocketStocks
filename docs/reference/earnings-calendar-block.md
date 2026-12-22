# Nasdaq earnings calendar: blocked to scripts

Nasdaq's earnings calendar (`api.nasdaq.com/api/calendar/earnings`) does not answer scripted clients, so earnings is paused.

## What was tested

- **2026-12-18, the portainer VM and John's PC.**
  Every scripted client stalled, ending in a read timeout or an HTTP/2 `INTERNAL_ERROR`, while a browser still got through.
  Changing request headers did not help.
  The earnings backfill stored no rows and the nightly `earnings_snapshot` job failed.
- **2026-12-21, John's Mac.**
  Chrome got the full calendar for 2026-12-22 at once.
  `curl` and the RocketStocks adapter, on the same network minutes apart, connected and then got no reply.
  The VM was not retested.

## Decision (John, 2026-12-21)

Drop earnings for now and add it back after the rewrite, from a source that allows automated use.
RocketStocks does not impersonate a browser or drive one to get past the filter.
The candidate sources looked at so far are recorded on issue #212.

Records: issues #170 and #212.
