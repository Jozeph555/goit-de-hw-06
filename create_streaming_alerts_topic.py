from kafka.admin import KafkaAdminClient, NewTopic
from configs import kafka_config

# Створення клієнта Kafka
admin_client = KafkaAdminClient(
    bootstrap_servers=kafka_config['bootstrap_servers'],
    security_protocol=kafka_config['security_protocol'],
    sasl_mechanism=kafka_config['sasl_mechanism'],
    sasl_plain_username=kafka_config['username'],
    sasl_plain_password=kafka_config['password']
)

# Визначення топіку для streaming алертів
my_name = "yosyp555"
alert_topic_name = f'{my_name}_streaming_alerts'

# Параметри топіку
num_partitions = 2
replication_factor = 1

# Створення топіку
new_topic = NewTopic(
    name=alert_topic_name,
    num_partitions=num_partitions,
    replication_factor=replication_factor
)

# Створення топіку для алертів
try:
    admin_client.create_topics(new_topics=[new_topic], validate_only=False)
    print(f"Streaming alerts topic created successfully:")
    print(f"\t{alert_topic_name}")
    print(f"Partitions: {num_partitions}")
    print(f"Replication factor: {replication_factor}")
except Exception as e:
    print(f"An error occurred: {e}")
    print("(Topic might already exist)")

# Перевіряємо список існуючих топіків
print("\nExisting topics with 'yosyp555':")
existing_topics = admin_client.list_topics()
for topic in existing_topics:
    if my_name in topic:
        print(f'\t{topic}')

# Закриття зв'язку з клієнтом
admin_client.close()
print("\nTopic creation completed!")