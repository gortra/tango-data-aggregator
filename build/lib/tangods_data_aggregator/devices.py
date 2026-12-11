"""Helpers shared by the two device classes."""

import inspect

import tango


def is_on(device) -> bool:
    return device.get_state() == tango.DevState.ON


async def resolve(value):
    """Await ``value`` if the proxy call returned an awaitable."""
    if inspect.isawaitable(value):
        return await value
    return value
