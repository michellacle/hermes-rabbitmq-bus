"""Hermes RabbitMQ participant platform plugin (adapter loaded lazily)."""


def register(ctx):
    from .tools import register_tools
    register_tools(ctx)
    from .adapter import register as register_adapter
    register_adapter(ctx)
