import json
from threading import Event, Lock
import paho.mqtt.client as mqtt

from main_setting import (
    MQTT_DEBUG,
    MQTT_KEEPALIVE,
    MQTT_PASSWORD,
    MQTT_PORT,
    MQTT_USERNAME,
)

# Расшифровка кодов ошибок, которые может вернуть MQTT-брокер при подключении
MQTT_RETURN_CODES = {
    1: "неверная версия протокола MQTT",
    2: "брокер отклонил идентификатор клиента",
    3: "брокер временно недоступен",
    4: "неверный логин или пароль",
    5: "нет прав доступа (проверь логин/пароль и allow_anonymous)",
}


class SensorMQTTClient:
    """
    Класс отвечает за связь с MQTT-брокером:
    подписывается на датчики и сохраняет их показания в словари.
    """

    def __init__(self, broker, sensors_config):
        self.broker = broker
        self.port = MQTT_PORT
        self.keepalive = MQTT_KEEPALIVE
        self.debug = MQTT_DEBUG
        self.connected = False

        # Создаём удобный словарь для быстрого поиска датчика по его MQTT-топику:
        # topic -> {"name": ..., "field": ..., "urgent": ...}
        self.topic_map = {}
        # Словарь с самыми свежими значениями: {"co2": 750, "t_inside": 23.5, ...}
        self.latest_data = {}
        # Словарь со списками всех значений за последний интервал: {"co2": [740, 750], ...}
        self.history = {}

        for sensor_name, info in sensors_config.items():
            topic = info["topic"]
            self.topic_map[topic] = {
                "name": sensor_name,
                "field": info["field"],
                "urgent": info["urgent"],
            }
            self.history[sensor_name] = []

        # Lock (замок) нужен, чтобы основной код и фоновый поток MQTT
        # не меняли словари latest_data и history одновременно
        self.lock = Lock()

        # Event (флажок) поднимается, когда приходит срочное сообщение (например, открыли окно)
        self.urgent_event = Event()

        # Создаём MQTT-клиент (поддерживаются и старая версия paho-mqtt 1.x, и новая 2.x)
        if hasattr(mqtt, "CallbackAPIVersion"):
            self.client = mqtt.Client(mqtt.CallbackAPIVersion.VERSION1, client_id="tion-control")
        else:
            self.client = mqtt.Client(client_id="tion-control")

        if MQTT_USERNAME is not None:
            self.client.username_pw_set(MQTT_USERNAME, MQTT_PASSWORD)

        # Если связь пропадёт, клиент будет пытаться переподключиться с паузой от 2 до 30 сек
        self.client.reconnect_delay_set(min_delay=2, max_delay=30)

        # Указываем функции, которые библиотека вызовет при подключении, разрыве и новом сообщении
        self.client.on_connect = self.on_connect
        self.client.on_disconnect = self.on_disconnect
        self.client.on_message = self.on_message

    def start(self):
        """Подключается к брокеру и запускает фоновый приём сообщений."""
        print(f"Подключение к MQTT-брокеру {self.broker}:{self.port}...")
        try:
            self.client.connect(self.broker, self.port, self.keepalive)
        except ConnectionRefusedError:
            print("MQTT: подключение отклонено (брокер не запущен или не слушает сеть).")
            self.client.connect_async(self.broker, self.port, self.keepalive)
        except PermissionError:
            print("MQTT: доступ заблокирован на этом ПК (проверь VPN, антивирус или брандмауэр).")
            self.client.connect_async(self.broker, self.port, self.keepalive)
        except TimeoutError:
            print("MQTT: истекло время ожидания (проверь IP-адрес и файрвол на компьютере с брокером).")
            self.client.connect_async(self.broker, self.port, self.keepalive)
        except OSError as err:
            print(f"MQTT: сетевая ошибка ({err}). Попробуем переподключиться в фоне.")
            self.client.connect_async(self.broker, self.port, self.keepalive)

        # Запускает отдельный фоновый поток, который постоянно слушает сеть
        self.client.loop_start()

    def stop(self):
        """Останавливает фоновый приём и закрывает соединение."""
        self.client.loop_stop()
        if self.connected:
            self.client.disconnect()

    def on_connect(self, client, userdata, flags, rc):
        """Вызывается автоматически, когда брокер ответил на подключение."""
        if rc == 0:
            self.connected = True
            print("MQTT подключён, подписываемся на датчики.")
            for topic in self.topic_map:
                client.subscribe(topic)
        else:
            self.connected = False
            reason = MQTT_RETURN_CODES.get(rc, f"неизвестный код {rc}")
            print(f"MQTT: брокер отказал в подключении ({reason}).")

    def on_disconnect(self, client, userdata, rc):
        """Вызывается автоматически при разрыве связи."""
        was_connected = self.connected
        self.connected = False
        if rc != 0 and was_connected:
            print("MQTT: связь с брокером прервалась, переподключаемся...")

    def on_message(self, client, userdata, message):
        """Вызывается автоматически каждый раз, когда датчик прислал новое сообщение."""
        # Проверяем, знаком ли нам этот топик
        if message.topic not in self.topic_map:
            return

        sensor_info = self.topic_map[message.topic]
        sensor_name = sensor_info["name"]
        json_field = sensor_info["field"]
        is_urgent = sensor_info["urgent"]

        # Превращаем сырые байты сообщения в текст, а затем в Python-словарь (из формата JSON)
        try:
            text = message.payload.decode("utf-8")
            payload = json.loads(text)
        except (UnicodeDecodeError, json.JSONDecodeError):
            return

        # Убеждаемся, что пришёл именно словарь и в нём есть нужное поле
        if not isinstance(payload, dict):
            return
        if json_field not in payload:
            return

        value = payload[json_field]
        if self.debug:
            print(f"[MQTT] {sensor_name} = {value}")

        # Безопасно (под замком) сохраняем новое значение
        with self.lock:
            self.latest_data[sensor_name] = value
            self.history[sensor_name].append(value)

        # Если датчик помечен как срочный — поднимаем флажок для немедленной реакции
        if is_urgent:
            self.urgent_event.set()

    def get_snapshot(self):
        """
        Возвращает копию последних данных и историю значений за прошедший интервал.
        После чтения очищает списки истории, чтобы начать копить их заново.
        """
        with self.lock:
            latest_copy = dict(self.latest_data)

            history_copy = {}
            for name, values_list in self.history.items():
                history_copy[name] = list(values_list)
                values_list.clear()

        return latest_copy, history_copy

    def peek_latest(self):
        """Просто возвращает копию последних данных, НЕ очищая историю (для команды sensors)."""
        with self.lock:
            return dict(self.latest_data)