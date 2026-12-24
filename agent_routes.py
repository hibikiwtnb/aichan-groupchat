"""Compatibility at boundaries that still carry legacy route IDs."""

ROUTE_ALIASES = {
    "opencode": "deepseek",
    "hydrogen": "gemini",
    "neon": "gemini",
    "carbon": "gemini",
}


def canonical_route(route):
    return ROUTE_ALIASES.get(route, route) if isinstance(route, str) else route


def canonical_route_keys(entries):
    return {
        canonical_route(route): entries.get(canonical_route(route), value)
        for route, value in entries.items()
    }
