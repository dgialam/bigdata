from confluent_kafka import Producer

# Cấu hình Producer
conf = {
    'bootstrap.servers': 'localhost:9092', # Thay bằng địa chỉ Kafka Broker của bạn
    'client.id': 'python-producer'
}

producer = Producer(conf)

def delivery_report(err, msg):
    """ Hàm callback để nhận thông báo sau khi gửi message """
    if err is not None:
        print(f"Lỗi khi gửi message: {err}")
    else:
        print(f"Message đã được gửi tới topic {msg.topic()} [Partition: {msg.partition()}]")

topic_name = 'my_topic'
data = 'Hello Kafka from Python'

# Gửi message (encode string thành bytes)
producer.produce(topic_name, data.encode('utf-8'), callback=delivery_report)

# Đảm bảo tất cả message trong buffer được gửi đi trước khi đóng
producer.flush()
