"""Store-and-forward telemetry agent for field devices.

Layout:
    domain/    pure policy: queue rules, scheduling, limiters, budget
    ports/     interfaces the domain depends on (transport, clock, storage)
    adapters/  concrete implementations (SQLite, MQTT, fake broker)
"""
