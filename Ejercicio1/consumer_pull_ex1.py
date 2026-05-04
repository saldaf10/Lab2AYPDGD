# consumer_pull_ex1.py
import boto3
import base64
import json
import time
import os
from collections import defaultdict

os.environ['AWS_SHARED_CREDENTIALS_FILE'] = './aws_credentials'

STREAM_NAME = "orders-stream"
REGION      = "us-east-1"

kinesis = boto3.client("kinesis", region_name=REGION)


def get_shard_ids(stream_name: str) -> list[str]:
    resp = kinesis.describe_stream_summary(StreamName=stream_name)
    shards = kinesis.list_shards(StreamName=stream_name)
    return [s["ShardId"] for s in shards["Shards"]]


def consume_shard(shard_id: str, iterator_type: str = "TRIM_HORIZON") -> list[dict]:
    """Read all available records from one shard."""
    resp = kinesis.get_shard_iterator(
        StreamName=STREAM_NAME,
        ShardId=shard_id,
        ShardIteratorType=iterator_type,
    )
    iterator  = resp["ShardIterator"]
    all_records = []
    empty_polls = 0

    while iterator and empty_polls < 3:
        resp    = kinesis.get_records(ShardIterator=iterator, Limit=100)
        records = resp["Records"]
        iterator = resp.get("NextShardIterator")

        if records:
            empty_polls = 0
            for rec in records:
                payload = json.loads(rec["Data"])
                payload["_seq"] = rec["SequenceNumber"]
                payload["_shard"] = shard_id
                all_records.append(payload)
        else:
            empty_polls += 1
            time.sleep(0.5)   # avoid hot-looping on empty shard

    return all_records


def consume_stream(iterator_type: str = "TRIM_HORIZON"):
    shard_ids   = get_shard_ids(STREAM_NAME)
    print(f"Stream '{STREAM_NAME}' has {len(shard_ids)} shard(s): {shard_ids}")

    # Diccionario para agrupar las categorias por shard (Ejercicio 1)
    category_by_shard = defaultdict(lambda: defaultdict(int))

    for shard_id in shard_ids:
        records = consume_shard(shard_id, iterator_type)
        print(f"  {shard_id}: {len(records)} records consumed")
        
        for r in records:
            category_by_shard[shard_id][r["category"]] += 1

    print("\n--- Conteo de Categorias por Shard (EJERCICIO 1) ---")
    for shard_id, categories in category_by_shard.items():
        print(f"\nShard: {shard_id}")
        if not categories:
            print("  (Sin registros)")
        for cat, count in sorted(categories.items()):
            print(f"  - {cat}: {count} records")

    print(f"\nTotal records globally: {sum(len(consume_shard(s)) for s in shard_ids)}")


if __name__ == "__main__":
    consume_stream(iterator_type="TRIM_HORIZON")
