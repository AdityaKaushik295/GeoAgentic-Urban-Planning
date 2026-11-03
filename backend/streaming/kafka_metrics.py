"""
Real Kafka measurements, read from the broker itself (nothing is estimated):

  begin / end offsets of each partition  -> how many messages the topic holds
  committed offset of the consumer group -> how far the consumer has finished
  lag = end offset - committed offset    -> messages waiting to be processed

Command line:
    python -m backend.streaming.kafka_metrics
"""
from kafka import TopicPartition

from backend.config import CONSUMER_GROUP, KAFKA_BOOTSTRAP, TOPIC_DLQ, TOPIC_EVENTS


def read_topic_offsets(reader, topic: str, with_lag: bool = True) -> dict | None:
    """`reader` is a KafkaConsumer used only to ask the broker questions (it never subscribes or polls)."""
    partitions = reader.partitions_for_topic(topic)
    if not partitions:
        return None
    tps = [TopicPartition(topic, p) for p in sorted(partitions)]
    begin, end = reader.beginning_offsets(tps), reader.end_offsets(tps)
    rows = []
    for tp in tps:
        row = {"partition": tp.partition, "begin": begin[tp], "end": end[tp], "messages": end[tp] - begin[tp]}
        if with_lag:
            committed = reader.committed(tp)
            row["committed"] = committed
            # a group that has never committed still has to read everything from the beginning
            row["lag"] = end[tp] - (committed if committed is not None else begin[tp])
        rows.append(row)
    result = {"topic": topic, "partitions": rows, "messages": sum(r["messages"] for r in rows)}
    if with_lag:
        result["lag"] = sum(r["lag"] for r in rows)
        result["consumed"] = result["messages"] - result["lag"]
    return result


def create_reader(group_id: str = CONSUMER_GROUP):
    from kafka import KafkaConsumer
    # group_id is needed to read the group's committed offsets; without subscribing it never joins the group
    return KafkaConsumer(bootstrap_servers=KAFKA_BOOTSTRAP, group_id=group_id, enable_auto_commit=False)


def get_metrics(reader) -> dict:
    return {"events": read_topic_offsets(reader, TOPIC_EVENTS, with_lag=True),
            "dlq": read_topic_offsets(reader, TOPIC_DLQ, with_lag=False)}


if __name__ == "__main__":
    reader = create_reader()
    try:
        m = get_metrics(reader)
    finally:
        reader.close(autocommit=False)
    for key in ("events", "dlq"):
        t = m[key]
        if t is None:
            print(f"{key}: topic not found"); continue
        print(f"\n{t['topic']}: {t['messages']} messages" + (f" | consumed {t['consumed']} | LAG {t['lag']}" if "lag" in t else ""))
        for p in t["partitions"]:
            extra = f" committed={p['committed']} lag={p['lag']}" if "lag" in p else ""
            print(f"  partition {p['partition']}: begin={p['begin']} end={p['end']}{extra}")