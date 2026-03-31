"""
Creates topics and generates test events for the ETL pipeline.
Run this BEFORE starting the Spark pipeline.
Let it run for at least 1 minute.
"""
from confluent_kafka.admin import AdminClient, NewTopic
from confluent_kafka import Producer
import json
import time
import random
import uuid
from datetime import datetime

# --- Create topics ---
admin = AdminClient({'bootstrap.servers': 'localhost:9092'})
DAY_MS = 24 * 60 * 60 * 1000

topics = [
    NewTopic('streaming.user.interactions', num_partitions=6,
             replication_factor=1,
             config={'retention.ms': str(30 * DAY_MS)}),
    NewTopic('streaming.user.dead-letter', num_partitions=1,
             replication_factor=1,
             config={'retention.ms': str(30 * DAY_MS)}),
]
futures = admin.create_topics(topics)
for topic, future in futures.items():
    try:
        future.result()
        print(f'Created topic: {topic}')
    except Exception as e:
        print(f'Topic {topic}: {e}')

# --- Generate events ---
producer = Producer({'bootstrap.servers': 'localhost:9092', 'acks': 'all'})

USERS = [f'user-{str(i).zfill(4)}' for i in range(1, 101)]
ACTIONS = ['play', 'pause', 'complete', 'skip', 'like', 'share']
SHOWS = ['show-alpha', 'show-beta', 'show-gamma', 'show-delta', 'show-epsilon']
EPISODES = {show: [f'{show}-ep-{i}' for i in range(1, 13)] for show in SHOWS}
DEVICES = ['web', 'mobile-ios', 'mobile-android', 'smart-tv', 'tablet']
COUNTRIES = ['US', 'GB', 'DE', 'FR', 'JP', 'BR', 'IN', 'CA', 'AU', 'MX']

delivered = 0
def on_delivery(err, msg):
    global delivered
    if not err:
        delivered += 1

print('\nGenerating events... (will run for 3 minutes)')
print('Start the Spark pipeline in another terminal while this runs.\n')

start = time.time()
seq = 0
DURATION = 180  # 3 minutes

while time.time() - start < DURATION:
    batch_start = time.time()

    for _ in range(20):  # 20 events/second
        user = random.choice(USERS)
        show = random.choice(SHOWS)

        # 95% valid events, 5% intentionally malformed (for dead letter testing)
        if random.random() < 0.95:
            event = {
                'event_id': str(uuid.uuid4()),
                'user_id': user,
                'action': random.choices(ACTIONS, weights=[40,15,20,10,10,5])[0],
                'content_id': random.choice(EPISODES[show]),
                'show_id': show,
                'device': random.choice(DEVICES),
                'country': random.choice(COUNTRIES),
                'timestamp': datetime.utcnow().isoformat() + 'Z',
                'duration_seconds': random.randint(0, 3600) if random.random() > 0.3 else 0,
                'session_id': f'session-{user}-{random.randint(1, 5)}',
            }
        else:
            # Malformed event (missing required fields)
            event = {
                'event_id': str(uuid.uuid4()),
                'bad_data': True,
                'timestamp': 'not-a-timestamp',
            }

        producer.produce(
            'streaming.user.interactions',
            key=user if 'user_id' in event else 'unknown',
            value=json.dumps(event),
            callback=on_delivery,
        )
        seq += 1
        producer.poll(0)

    elapsed = time.time() - batch_start
    if elapsed < 1.0:
        time.sleep(1.0 - elapsed)

    elapsed_total = int(time.time() - start)
    if elapsed_total % 10 == 0 and seq % 20 == 0:
        print(f'  [{elapsed_total}s] Generated: {seq}, Delivered: {delivered}')

producer.flush()
print(f'\nDone! Generated {seq} events.')