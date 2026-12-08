"""Synchronous Event Hubs sender. Construction alone sends no event."""

import json


class EventHubSender:
    def __init__(self, connection_string, eventhub_name):
        from azure.eventhub import EventHubProducerClient

        self.client = EventHubProducerClient.from_connection_string(
            connection_string,
            eventhub_name=eventhub_name,
            buffered_mode=False,
            retry_total=3,
            retry_backoff_factor=1,
        )

    def send(self, body, partition_key):
        from azure.eventhub import EventData

        batch = self.client.create_batch(partition_key=partition_key)
        event = EventData(json.dumps(body, ensure_ascii=False, separators=(",", ":")))
        event.properties = {"event_id": body["event_id"], "schema_version": 1}
        batch.add(event)  # Oversized event fails; never mark its outbox row as published.
        self.client.send_batch(batch, timeout=30)

    def close(self):
        self.client.close()
