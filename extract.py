import csv
import time
import random
from kafka import KafkaProducer

# === Cấu hình Kafka ===
KAFKA_BROKER = "localhost:9092"
TOPIC_NAME = "transactions"

# === Khởi tạo Kafka Producer ===
producer = KafkaProducer(bootstrap_servers=KAFKA_BROKER)

def send_csv_to_kafka(csv_file):
    with open(csv_file, "r", encoding="utf-8") as f:
        reader = csv.reader(f)
        header = next(reader)  # bỏ dòng tiêu đề

        for row in reader:
            # Ghép thành chuỗi CSV
            message = ",".join(row)
            # Gửi vào Kafka
            producer.send(TOPIC_NAME, value=message.encode("utf-8"))
            print(f"Đã gửi: {message}")
            # Tạm dừng 1–3 giây
            time.sleep(random.uniform(1, 3))

    producer.flush()
    print("✅ Đã gửi xong toàn bộ dữ liệu!")

if __name__ == "__main__":
    CSV_FILE_PATH = "/home/hahuy2004/DE_Project/2_ODAP_Project/data/transactions.csv"  # Đổi đường dẫn nếu cần
    send_csv_to_kafka(CSV_FILE_PATH)
