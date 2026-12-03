import asyncio
import datetime
import logging
import queue
from threading import Event, Thread
from tion_btle import TionS3 as Breezer

# Скрываем лишние технические сообщения DEBUG от библиотек Bluetooth и asyncio,
# оставляем только важные предупреждения, ошибки и наши обычные print(...)
logging.getLogger().setLevel(logging.WARNING)
logging.getLogger("tion_btle").setLevel(logging.WARNING)
logging.getLogger("bleak").setLevel(logging.WARNING)
logging.getLogger("asyncio").setLevel(logging.WARNING)

from main_setting import (
    BREEZER_MAC,
    CONTROL_INTERVAL_SEC,
    MQTT_BROKER,
    SENSORS_CONFIG,
    T_SAFE,
    T_TUNING_START,
    WINDOW_OPENED,
    create_default_settings,
    get_cooling_max_speed,
)
from mqtt_client import SensorMQTTClient
from tion3_tuning import combine_settings, limit_settings, make_off_settings


def create_initial_state():
    """
    Создаёт словарь с текущим состоянием программы:
    что отправляли бризеру в последний раз, какие данные были на прошлом шаге
    и какие режимы сейчас активны.
    """
    return {
        "last_sent": make_off_settings(),  # Последние успешно отправленные настройки
        "prev_data": {},                   # Показания датчиков с прошлого шага
        "co2_aim": False,                  # Активно ли сейчас проветривание по CO2
        "heating_aim": False,              # Активен ли сейчас нагрев
        "cooling_aim": False,              # Активно ли сейчас охлаждение
        "manual_mode": False,              # True, если скорость задана вручную командой speed
        "check_requested": False,          # True, только если проверку вызвали командой check
    }


async def send_tuning(device, ble_lock, state, tuning, retries=5):
    """
    Отправляет словарь настроек tuning на бризер по Bluetooth.
    Если Bluetooth сбоит, делает до 5 попыток с паузой 2 секунды.
    """
    print("Отправляем на бризер:", tuning)

    # Асинхронный замок гарантирует, что две команды не пойдут в Bluetooth одновременно
    async with ble_lock:
        for attempt in range(1, retries + 1):
            try:
                response = await device.set(tuning)
                print("Ответ бризера:", response)
                # Запоминаем копию отправленных настроек
                state["last_sent"] = tuning.copy()
                return True
            except Exception as err:
                print(f"Ошибка BLE (попытка {attempt}/{retries}): {err}")
                await asyncio.sleep(2)

    print("Не удалось связаться с бризером, повторим на следующем шаге.")
    return False


def calc_trend(sensor_name, current_value, history_list, prev_data):
    """
    Считает скорость изменения показаний датчика (тренд):
    > 0 — показатель растёт, < 0 — падает, 0 — не меняется.
    """
    # Для CO2, если накопилось 3 и больше измерений, считаем среднее изменение за один замер:
    # (последнее - первое) / количество интервалов между ними
    if sensor_name == "co2" and len(history_list) > 2:
        first_val = float(history_list[0])
        last_val = float(history_list[-1])
        return (last_val - first_val) / (len(history_list) - 1)

    # Для остальных датчиков (или если мало точек) — просто разница с прошлым шагом
    if sensor_name in prev_data:
        return float(current_value) - float(prev_data[sensor_name])

    return 0.0


def step_heating(data, state, settings):
    """Решает, нужен ли сейчас обогрев, и возвращает желаемые настройки бризера."""
    # Если обогрев выключен в настройках или нет данных о температуре в комнате
    if not settings["heating_ctrl"] or "t_inside" not in data:
        state["heating_aim"] = False
        return make_off_settings()

    t_in = float(data["t_inside"])
    t_in_prev = float(state["prev_data"].get("t_inside", t_in))
    tuning = state["last_sent"].copy()

    t_start = settings["t_targ"] - settings["t_delta"]
    t_stop = settings["t_targ"] - settings["t_delta"] * settings["t_hysteresis_rate"]

    # Случай 1: нагрев ещё не был включён, но в комнате стало слишком холодно
    if not state["heating_aim"] and t_in < t_start:
        state["heating_aim"] = True
        tuning["state"] = "on"
        tuning["heater"] = "on"
        tuning["heater_temp"] = int(settings["t_targ"] + settings["t_delta"] + settings["heating_t_step"])
        tuning["fan_speed"] = settings["heating_speed_step"]
        return tuning

    # Случай 2: нагрев уже работает
    if state["heating_aim"]:
        # Продолжаем греть, пока не достигнем порога отключения t_stop
        if t_in < t_stop:
            tuning["state"] = "on"
            tuning["heater"] = "on"
            # Если температура в комнате всё равно падает — усиливаем обогрев
            if t_in < t_in_prev:
                tuning["fan_speed"] += settings["heating_speed_step"]
                tuning["heater_temp"] += settings["heating_t_step"]
            return tuning
        else:
            # Комната прогрелась — выключаем режим нагрева
            state["heating_aim"] = False

    return make_off_settings()


def step_co2(data, co2_trend, state, settings):
    """Решает, нужно ли проветривание по CO2, и возвращает желаемые настройки бризера."""
    if not settings["co2_ctrl"] or "co2" not in data:
        state["co2_aim"] = False
        return make_off_settings()

    co2_val = int(data["co2"])
    co2_max = settings["co2_targ_min"] + settings["co2_hysteresis"]
    tuning = state["last_sent"].copy()

    # Случай 1: проветривание не работало, но CO2 превысил верхний порог (например, 800 ppm)
    if not state["co2_aim"] and co2_val > co2_max:
        state["co2_aim"] = True
        tuning["state"] = "on"
        tuning["fan_speed"] = 1
        return tuning

    # Случай 2: проветривание уже работает
    if state["co2_aim"]:
        # Работаем, пока CO2 не опустится до нижнего порога (например, 600 ppm)
        if co2_val > settings["co2_targ_min"]:
            tuning["state"] = "on"
            tuning["heater_temp"] = T_TUNING_START
            # Если уровень CO2 продолжает расти — прибавляем скорость вентилятора
            if co2_trend > 0.05:
                tuning["fan_speed"] += 1
            return tuning
        else:
            # Воздух свежий — выключаем режим проветривания
            state["co2_aim"] = False

    return make_off_settings()


def step_cooling(data, state, settings):
    """Решает, нужно ли охлаждение уличным воздухом, и возвращает желаемые настройки."""
    if not settings["cooling_ctrl"] or "t_inside" not in data or "t_outside" not in data:
        state["cooling_aim"] = False
        return make_off_settings()

    t_in = float(data["t_inside"])
    t_out = float(data["t_outside"])
    t_in_prev = float(state["prev_data"].get("t_inside", t_in))

    # На сколько градусов на улице прохладнее, чем в комнате
    dt_out = t_in - t_out
    # Безопасная разница температур с учётом минимальной температуры T_SAFE
    dt_safe = min(dt_out, t_in - T_SAFE)
    tuning = state["last_sent"].copy()

    t_start = settings["t_targ"] + settings["t_delta"]
    t_stop = settings["t_targ"] + settings["t_delta"] * settings["t_hysteresis_rate"]

    # Случай 1: охлаждение не работало, в комнате жарко и на улице заметно холоднее
    if not state["cooling_aim"] and t_in > t_start and dt_out > settings["cooling_delta_on"]:
        state["cooling_aim"] = True
        tuning = make_off_settings()
        tuning["state"] = "on"
        max_spd = get_cooling_max_speed(dt_safe)
        tuning["fan_speed"] = min(settings["cooling_speed_step"], max_spd)
        tuning["heater_temp"] = int(settings["t_targ"] - settings["t_delta"] - settings["cooling_t_step"])
        return tuning

    # Случай 2: охлаждение уже работает
    if state["cooling_aim"]:
        if t_in > t_stop and dt_out > settings["cooling_delta_on"]:
            tuning["state"] = "on"
            # Если в комнате всё ещё становится теплее — усиливаем охлаждение
            if t_in > t_in_prev:
                tuning["heater_temp"] -= settings["cooling_t_step"]
                # Проверяем пределы; если температура уже упёрлась в минимум — поднимаем скорость
                temp_hit_limit = limit_settings(tuning, settings["max_user_speed"])
                if temp_hit_limit:
                    max_spd = get_cooling_max_speed(dt_safe)
                    new_speed = tuning["fan_speed"] + settings["cooling_speed_step"]
                    tuning["fan_speed"] = min(new_speed, max_spd)
            return tuning
        else:
            # Охладили достаточно или на улице стало слишком тепло
            state["cooling_aim"] = False

    return make_off_settings()


async def control_step(device, ble_lock, mqtt_client, state, settings):
    """Один полный цикл: читаем датчики -> принимаем решение -> отправляем на бризер."""
    # Запоминаем, была ли эта проверка вызвана вручную командой check, и сразу сбрасываем флаг
    is_manual_check = state["check_requested"]
    state["check_requested"] = False

    data, history = mqtt_client.get_snapshot()
    now_text = datetime.datetime.now().strftime("[%Y-%m-%d %H:%M:%S]")

    # Считаем тренды для основных датчиков, которые уже прислали данные
    trends = {}
    for name in ("co2", "t_inside", "t_outside"):
        if name in data:
            trend_val = calc_trend(name, data[name], history[name], state["prev_data"])
            trends[name] = round(trend_val, 3)

    print(f"{now_text} Датчики: {data} | Тренды: {trends}")

    # Если включён ручной режим — не меняем скорость автоматически,
    # только обновляем прошлые показания датчиков и выходим из шага
    if state["manual_mode"]:
        print("Включён ручной режим (для возврата автоматики введите: auto)")
        state["prev_data"] = dict(data)
        return

    # Проверяем, открыто ли хотя бы одно окно
    # Используем "is WINDOW_OPENED", чтобы не перепутать False с числом 0 или None
    left_open = data.get("window_left") is WINDOW_OPENED
    right_open = data.get("window_right") is WINDOW_OPENED
    window_open = settings["window_ctrl"] and (left_open or right_open)

    if window_open:
        print("Окно открыто — выключаем бризер.")
        state["co2_aim"] = False
        state["heating_aim"] = False
        state["cooling_aim"] = False
        target = make_off_settings()
    else:
        # Опрашиваем все три режима по очереди
        heating_tuning = step_heating(data, state, settings)
        co2_tuning = step_co2(data, trends.get("co2", 0.0), state, settings)
        cooling_tuning = step_cooling(data, state, settings)

        # Объединяем три решения в одну итоговую команду
        candidates = [heating_tuning, co2_tuning, cooling_tuning]
        target = combine_settings(candidates, state["heating_aim"], settings["max_user_speed"])

    # Сохраняем текущие показания как «прошлые» для следующего шага
    state["prev_data"] = dict(data)

    # Отправляем команду на бризер только если настройки реально изменились
    if target != state["last_sent"]:
        await send_tuning(device, ble_lock, state, target)
    elif is_manual_check:
        # Это сообщение печатается ТОЛЬКО в ответ на команду check
        print("Режим бризера менять не требуется.")


async def control_loop(device, ble_lock, mqtt_client, state, settings, stop_event):
    """Бесконечный цикл автоуправления: срабатывает по таймеру или по срочному событию."""
    # При старте на всякий случай выключаем бризер и сразу делаем первую проверку
    await send_tuning(device, ble_lock, state, make_off_settings())
    await control_step(device, ble_lock, mqtt_client, state, settings)

    seconds_passed = 0
    while not stop_event.is_set():
        # Если сработал срочный датчик или ввели команду check/auto — проверяем немедленно
        if mqtt_client.urgent_event.is_set():
            mqtt_client.urgent_event.clear()
            await control_step(device, ble_lock, mqtt_client, state, settings)
            seconds_passed = 0
        # Иначе ждём, пока пройдёт CONTROL_INTERVAL_SEC (120 секунд)
        elif seconds_passed >= CONTROL_INTERVAL_SEC:
            await control_step(device, ble_lock, mqtt_client, state, settings)
            seconds_passed = 0

        await asyncio.sleep(1)
        seconds_passed += 1

    # Перед завершением программы аккуратно выключаем бризер
    print("Выключаю бризер перед выходом...")
    await send_tuning(device, ble_lock, state, make_off_settings())


def input_reader(commands_queue, stop_event):
    """
    Читает команды, которые пользователь печатает в консоли.
    Работает в отдельном потоке, потому что обычная функция input() останавливает выполнение.
    """
    while not stop_event.is_set():
        try:
            cmd = input().strip()
        except EOFError:
            break

        if cmd == "exit":
            stop_event.set()
            break

        if cmd != "":
            commands_queue.put(cmd)


async def handle_commands(device, ble_lock, mqtt_client, state, settings, commands_queue, stop_event):
    """Разбирает и выполняет команды из консоли."""
    while not stop_event.is_set():
        while not commands_queue.empty():
            cmd = commands_queue.get()

            if cmd == "sensors":
                print("Последние данные:", mqtt_client.peek_latest())

            elif cmd == "aim":
                print(
                    f"co2={state['co2_aim']}, "
                    f"heat={state['heating_aim']}, "
                    f"cool={state['cooling_aim']}, "
                    f"manual={state['manual_mode']}"
                )

            elif cmd == "check":
                if state["manual_mode"]:
                    print("Сейчас включён ручной режим. Для пересчёта автоматикой введите: auto")
                else:
                    print("Запускаю пересчёт по датчикам...")
                    state["check_requested"] = True
                    # Поднимаем флажок срочной проверки: control_loop сразу вызовет control_step()
                    mqtt_client.urgent_event.set()

            elif cmd == "speed":
                if state["manual_mode"]:
                    mode_text = "ручной"
                else:
                    mode_text = "авто"

                # Если бризер выключен — показываем скорость 0
                if state["last_sent"]["state"] == "on":
                    cur_speed = state["last_sent"]["fan_speed"]
                else:
                    cur_speed = 0

                print(
                    f"Текущая скорость: {cur_speed} "
                    f"(режим: {mode_text}, лимит авторежима: {settings['max_user_speed']})"
                )

            elif cmd.startswith("speed "):
                # Разбиваем ввод по пробелу, например "speed 3" -> ["speed", "3"]
                parts = cmd.split()
                if len(parts) == 2 and parts[1].isdigit():
                    new_speed = int(parts[1])

                    if new_speed == 0:
                        # Скорость 0 — выключаем бризер вручную
                        ok = await send_tuning(device, ble_lock, state, make_off_settings())
                        if ok:
                            state["manual_mode"] = True
                            state["co2_aim"] = False
                            state["heating_aim"] = False
                            state["cooling_aim"] = False
                            print("Бризер выключен вручную (для возврата автоматики введите: auto)")

                    elif 1 <= new_speed <= 6:
                        # Копируем текущие настройки, включаем бризер и ставим нужную скорость
                        tuning = state["last_sent"].copy()
                        tuning["state"] = "on"
                        tuning["fan_speed"] = new_speed

                        ok = await send_tuning(device, ble_lock, state, tuning)
                        if ok:
                            state["manual_mode"] = True
                            state["co2_aim"] = False
                            state["heating_aim"] = False
                            state["cooling_aim"] = False
                            print(f"Установлена ручная скорость: {new_speed} (для авторежима введите: auto)")
                    else:
                        print("Ошибка: скорость должна быть числом от 0 (выкл) до 6.")
                else:
                    print("Неверный формат. Пример: speed 3 (число от 0 до 6)")

            elif cmd == "auto":
                # Возвращаем управление автоматике и запускаем немедленную проверку датчиков
                state["manual_mode"] = False
                settings["co2_ctrl"] = True
                settings["heating_ctrl"] = True
                settings["cooling_ctrl"] = True
                state["check_requested"] = True
                print("Включён автоматический режим. Проверяю датчики...")
                mqtt_client.urgent_event.set()

            elif cmd == "tion":
                async with ble_lock:
                    try:
                        print(await device.get())
                    except Exception as err:
                        print("Ошибка чтения бризера:", err)

            elif cmd == "pair":
                async with ble_lock:
                    try:
                        print(await device.pair())
                    except Exception as err:
                        print("Ошибка сопряжения:", err)

            elif cmd == "reset":
                state["manual_mode"] = False
                state["check_requested"] = False
                state["co2_aim"] = False
                state["heating_aim"] = False
                state["cooling_aim"] = False
                await send_tuning(device, ble_lock, state, make_off_settings())

            elif cmd == "stop":
                settings["co2_ctrl"] = False
                settings["heating_ctrl"] = False
                settings["cooling_ctrl"] = False
                state["manual_mode"] = False
                state["check_requested"] = False
                state["co2_aim"] = False
                state["heating_aim"] = False
                state["cooling_aim"] = False
                await send_tuning(device, ble_lock, state, make_off_settings())
                print("Автоуправление остановлено.")

            elif cmd == "t++":
                settings["t_targ"] += 1
                print(f"t_targ = {settings['t_targ']}")

            elif cmd == "t--":
                settings["t_targ"] -= 1
                print(f"t_targ = {settings['t_targ']}")

            elif cmd == "co2++":
                settings["co2_targ_min"] += settings["co2_step"]
                co2_max = settings["co2_targ_min"] + settings["co2_hysteresis"]
                print(f"CO2: {settings['co2_targ_min']}..{co2_max}")

            elif cmd == "co2--":
                settings["co2_targ_min"] -= settings["co2_step"]
                co2_max = settings["co2_targ_min"] + settings["co2_hysteresis"]
                print(f"CO2: {settings['co2_targ_min']}..{co2_max}")

            elif cmd == "s++":
                if settings["max_user_speed"] < 6:
                    settings["max_user_speed"] += 1
                print(f"max_user_speed = {settings['max_user_speed']}")

            elif cmd == "s--":
                if settings["max_user_speed"] > 1:
                    settings["max_user_speed"] -= 1
                print(f"max_user_speed = {settings['max_user_speed']}")

            elif cmd == "w+":
                settings["window_ctrl"] = True
                print("window_ctrl = True")

            elif cmd == "w-":
                settings["window_ctrl"] = False
                print("window_ctrl = False")

            else:
                print(
                    "Команды: sensors, aim, tion, check, speed, speed 0..6, auto, "
                    "pair, reset, stop, t++/t--, co2++/co2--, s++/s--, w+/w-, exit"
                )

        # Небольшая пауза, чтобы не нагружать процессор впустую
        await asyncio.sleep(0.1)


async def main():
    # 1. Загружаем начальные настройки и состояние
    settings = create_default_settings()
    state = create_initial_state()

    # 2. Запускаем клиент MQTT и даём ему 2 секунды, чтобы успеть подключиться
    mqtt_client = SensorMQTTClient(MQTT_BROKER, SENSORS_CONFIG)
    mqtt_client.start()
    await asyncio.sleep(2)

    # 3. Создаём объект для работы с бризером и замок для Bluetooth
    device = Breezer(BREEZER_MAC)
    ble_lock = asyncio.Lock()

    # 4. Запускаем фоновый поток для чтения команд с клавиатуры
    commands_queue = queue.Queue()
    stop_event = Event()
    input_thread = Thread(target=input_reader, args=(commands_queue, stop_event), daemon=True)
    input_thread.start()

    # 5. Запускаем одновременно цикл управления и обработчик консольных команд
    try:
        await asyncio.gather(
            control_loop(device, ble_lock, mqtt_client, state, settings, stop_event),
            handle_commands(device, ble_lock, mqtt_client, state, settings, commands_queue, stop_event),
        )
    finally:
        # Даже если возникнет ошибка, обязательно отключаемся от MQTT
        mqtt_client.stop()


# Точка входа: запускаем асинхронную функцию main()
if __name__ == "__main__":
    asyncio.run(main())