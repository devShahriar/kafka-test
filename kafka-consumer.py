from kafka import KafkaConsumer
import ssl, sys

if len(sys.argv) < 2:
    print("Usage: python3 kafka_consumer.py <topic> [max]")
    sys.exit(1)

topic, max_msg = sys.argv[1], int(sys.argv[2] if len(sys.argv) > 2 else 10)
ctx = ssl.create_default_context()
ctx.check_hostname = ctx.verify_mode = False

c = KafkaConsumer(topic, bootstrap_servers='vpce-09aee1da904dd01d3-dxyol9rq.vpce-svc-0594f812d8aeb6271.ap-southeast-1.vpce.amazonaws.com:9092', security_protocol='SSL', ssl_context=ctx, auto_offset_reset='earliest', group_id=f'test-{topic}', key_deserializer=lambda m: m.decode('utf-8') if m else None, consumer_timeout_ms=30000)

print(f"Topic: {topic} | Max: {max_msg}\n")
count = 0
try:
    for m in c:
        count += 1
        print(f"{count}. Key: {m.key} | Offset: {m.offset} | Size: {len(m.value)} bytes")
        if count >= max_msg: break
except: pass
finally:
    c.close()
    print(f"\n✅ Done! Read {count} messages")
