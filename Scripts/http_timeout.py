"""A default timeout for every ``requests`` call that does not set one.

``espn_api`` calls ``requests.get`` with no timeout, and ``requests`` then waits for
ever. On 2026-12-07 ESPN stopped answering mid-response and one live refresh hung for
three weeks, blocked on a single socket read, with nothing in the log. The calls are
inside the library, so the default is set underneath it. ``socket.setdefaulttimeout``
is not enough: ``requests`` passes an explicit ``None`` that overrides it.
"""

import requests

#: Seconds to connect, and seconds to wait between bytes. The second is not a cap on
#: the whole download, so a slow but moving response is never cut off.
DEFAULT_TIMEOUT = (10, 60)


def install(timeout=DEFAULT_TIMEOUT) -> None:
    """Apply ``timeout`` to every request made without one. Safe to call twice.

    Args:
        timeout: Anything ``requests`` accepts. A caller's own timeout still wins.
    """
    adapter = requests.adapters.HTTPAdapter
    original = getattr(adapter.send, "_without_default", adapter.send)

    def send(self, request, stream=False, timeout=None, **kwargs):
        return original(self, request, stream=stream,
                        timeout=default if timeout is None else timeout, **kwargs)

    default = timeout
    send._without_default = original
    adapter.send = send
