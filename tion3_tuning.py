from main_setting import T_SAFE, T_TUNING_START


def make_off_settings():
    """
    Создаёт обычный словарь настроек для выключенного бризера.
    Именно в таком формате словарь принимает библиотека tion_btle.
    """
    return {
        "state": "off",              # "on" (включён) или "off" (выключен)
        "heater": "on",              # "on" или "off" (обогреватель)
        "mode": "outside",           # "outside" (с улицы), "recirculation" или "mixed"
        "heater_temp": T_TUNING_START,  # Целевая температура нагревателя (°C)
        "fan_speed": 1,              # Скорость вентилятора (от 1 до 6)
    }


def limit_settings(tuning, max_speed):
    """
    Проверяет, чтобы температура и скорость не выходили за допустимые рамки.
    Меняет словарь tuning прямо на месте.
    Возвращает True, если температура упёрлась в минимальный или максимальный предел.
    """
    temp = round(tuning["heater_temp"])
    temp_hit_limit = False

    # Температура нагревателя должна быть от T_SAFE до 30 °C
    if temp < T_SAFE:
        temp = T_SAFE
        temp_hit_limit = True
    elif temp > 30:
        temp = 30
        temp_hit_limit = True

    tuning["heater_temp"] = int(temp)

    # Сначала ограничиваем предел пользователя от 1 до 6
    speed_limit = max_speed
    if speed_limit < 1:
        speed_limit = 1
    elif speed_limit > 6:
        speed_limit = 6

    # Затем ограничиваем саму скорость вентилятора от 1 до speed_limit
    speed = int(tuning["fan_speed"])
    if speed < 1:
        speed = 1
    elif speed > speed_limit:
        speed = speed_limit

    tuning["fan_speed"] = speed
    return temp_hit_limit


def combine_settings(candidates, heating_active, max_speed):
    """
    Принимает список словарей настроек от трёх режимов (нагрев, CO2, охлаждение)
    и объединяет их в один итоговый словарь для отправки на бризер.
    """
    # 1. Отбираем только те режимы, которые хотят включить бризер ("state" == "on")
    active_list = []
    for item in candidates:
        if item["state"] == "on":
            active_list.append(item)

    # Если ни один режим не требует работы — возвращаем настройки «выключено»
    if len(active_list) == 0:
        return make_off_settings()

    # 2. Определяем режим забора воздуха ("mode")
    # Если все активные режимы хотят один и тот же mode — берём его, иначе ставим "mixed"
    first_mode = active_list[0]["mode"]
    combined_mode = first_mode
    for item in active_list:
        if item["mode"] != first_mode:
            combined_mode = "mixed"
            break

    # 3. Определяем, нужно ли включать нагреватель ("heater")
    # Если хотя бы один режим просит "on", включаем нагреватель
    combined_heater = "off"
    for item in active_list:
        if item["heater"] == "on":
            combined_heater = "on"
            break

    # 4. Выбираем температуру нагревателя и скорость вентилятора
    combined_temp = active_list[0]["heater_temp"]
    combined_speed = active_list[0]["fan_speed"]

    for item in active_list:
        # Если сейчас идёт нагрев — берём самую высокую температуру, иначе самую низкую
        if heating_active:
            if item["heater_temp"] > combined_temp:
                combined_temp = item["heater_temp"]
        else:
            if item["heater_temp"] < combined_temp:
                combined_temp = item["heater_temp"]

        # Скорость всегда берём максимальную из запрошенных
        if item["fan_speed"] > combined_speed:
            combined_speed = item["fan_speed"]

    # Собираем итоговый словарь и проверяем его границы
    result = {
        "state": "on",
        "heater": combined_heater,
        "mode": combined_mode,
        "heater_temp": combined_temp,
        "fan_speed": combined_speed,
    }
    limit_settings(result, max_speed)
    return result