from kafka import KafkaConsumer
from configs import kafka_config
import json
from datetime import datetime

# Створення Kafka Consumer для читання streaming алертів
consumer = KafkaConsumer(
    bootstrap_servers=kafka_config['bootstrap_servers'],
    security_protocol=kafka_config['security_protocol'],
    sasl_mechanism=kafka_config['sasl_mechanism'],
    sasl_plain_username=kafka_config['username'],
    sasl_plain_password=kafka_config['password'],
    value_deserializer=lambda v: json.loads(v.decode('utf-8')),
    key_deserializer=lambda v: v.decode('utf-8') if v else None,
    auto_offset_reset='latest',  # Тільки нові алерти
    enable_auto_commit=True,
    group_id='streaming_alerts_consumer'
)

# Назва топіку з streaming алертами
my_name = "yosyp555"
alerts_topic = f'{my_name}_streaming_alerts'

# Підписка на топік з алертами
consumer.subscribe([alerts_topic])

print("STREAMING ALERTS MONITORING SYSTEM")
print("*" * 30)
print(f"Monitoring topic: {alerts_topic}")
print("Waiting for streaming alerts...")
print("*" * 30)

# Лічильники алертів
total_alerts = 0
alert_codes = {}


def format_timestamp(timestamp_str):
    """Форматування часу для кращого відображення"""
    try:
        # Різні формати timestamp
        if 'T' in timestamp_str:
            dt = datetime.fromisoformat(timestamp_str.replace('Z', '+00:00'))
        else:
            dt = datetime.strptime(timestamp_str, '%Y-%m-%d %H:%M:%S.%f')
        return dt.strftime('%H:%M:%S')
    except:
        return timestamp_str


try:
    for message in consumer:
        alert_data = message.value
        sensor_key = message.key
        total_alerts += 1

        # Статистика по кодах алертів
        code = alert_data.get('code', 'unknown')
        alert_codes[code] = alert_codes.get(code, 0) + 1

        print('*' * 30)
        print(alert_data)
        print(f"STREAMING ALERT #{total_alerts} - CODE {code}")

        # Виводимо деталі алерту
        print(f"Sensor ID: {sensor_key}")
        print(f"Alert Code: {code}")
        print(f"Message: {alert_data.get('message', 'No message')}")

        # Інформація про вікно часу
        if 'window' in alert_data:
            window = alert_data['window']
            print(f"Time Window:")
            print(f"  Start: {window.get('start', 'N/A')}")
            print(f"  End: {window.get('end', 'N/A')}")

        # Середні значення
        print(f"Aggregated Values:")
        print(f"  Average Temperature: {alert_data.get('t_avg', 'N/A')}°C")
        print(f"  Average Humidity: {alert_data.get('h_avg', 'N/A')}%")

        # Час створення алерту
        timestamp = alert_data.get('timestamp', 'N/A')
        print(f"Alert Time: {format_timestamp(timestamp) if timestamp != 'N/A' else 'N/A'}")

        print("*" * 30)

except KeyboardInterrupt:
    print(f"\nSTOPPING STREAMING ALERTS MONITOR")
    print(f"\nFINAL STATISTICS:")
    print(f"  Total Alerts Received: {total_alerts}")
    if alert_codes:
        print(f"  Alert Codes Distribution:")
        for code, count in sorted(alert_codes.items()):
            print(f"    Code {code}: {count} alerts")
    else:
        print("  No alerts received")
    print("=" * 50)
except Exception as e:
    print(f"Error reading streaming alerts: {e}")
finally:
    consumer.close()
    print("Consumer closed")
