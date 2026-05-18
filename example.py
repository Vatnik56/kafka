from kafka_api import KafkaAPI
import pandas as pd

# Создаём экземпляр API
api = KafkaAPI()

# 1. Создаём топик
api.create_topic("market_analysis")

# 2. Подготавливаем данные
df = pd.DataFrame({
    'product': ['Ноутбук', 'Мышь', 'Клавиатура', 'Монитор'],
    'price': [50000, 1500, 3000, 25000],
    'quantity': [10, 100, 50, 15]
})
print("Исходные данные:")
print(df)

# 3. Отправляем данные в Kafka
api.produce_data("market_analysis", df)

# 4. Читаем данные из Kafka
result_df = api.consume_data("market_analysis")
print("\nПрочитанные данные из Kafka:")
print(result_df)

# 5. Удаляем топик (закомментировано, чтобы случайно не удалить)
# api.delete_topic("market_analysis")