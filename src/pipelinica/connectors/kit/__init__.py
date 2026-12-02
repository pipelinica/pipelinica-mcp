"""Building blocks shared by connectors, so each connector holds only what is specific to its API.

- ``retry.call_with_retry``: exponential backoff with jitter for transient and quota errors
- ``pagination.paginate``: iterate a cursor-paginated API, with loop protection
- ``polling.poll_until``: wait for an async report, always with a timeout
- ``windows.split_window``: split a date range into chunks the API accepts
- ``http``: the request timeout, network and 429/5xx errors, and ``retried`` within the run deadline
"""
