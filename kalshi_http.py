"""
Kalshi requests. Reads share connections: opening a new one adds about 30 ms.

Orders always open their own. A shared one can have died while the computer slept or changed
networks, and an order sent on it would be lost.
"""
import httpx

_client = httpx.Client(limits=httpx.Limits(max_keepalive_connections=20, keepalive_expiry=5))
get, post = _client.get, httpx.post
