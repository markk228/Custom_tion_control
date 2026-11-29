import asyncio
from tion_btle import TionS3 as Breezer
from main_setting import BREEZER_MAC


async def main():
    # Создаём объект для общения с бризером по его Bluetooth MAC-адресу
    device = Breezer(BREEZER_MAC)

    # Строку ниже нужно раскомментировать ТОЛЬКО ОДИН РАЗ,
    # когда на самом бризере включён режим сопряжения (Pair):
    # print("Результат сопряжения:", await device.pair())

    # Запрашиваем текущее состояние бризера (скорость, температура, включён ли он)
    status = await device.get()
    print("Статус бризера:", status)


# Запускаем асинхронную проверку
if __name__ == "__main__":
    asyncio.run(main())