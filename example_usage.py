import asyncio
import sys
import websockets

async def receive_messages(websocket):
    """Асинхронная функция для приема сообщений от сервера."""
    try:
        async for message in websocket:
            print(f"\n[Сервер]: {message}")
            # Возвращаем приглашение к вводу после вывода сообщения
            print("> ", end="", flush=True)
    except websockets.exceptions.ConnectionClosed:
        print("\nСоединение с сервером закрыто.")

async def send_messages(websocket):
    """Асинхронная функция для чтения консоли и отправки сообщений."""
    loop = asyncio.get_running_loop()
    while True:
        # sys.stdin.readline используется вместо input(),
        # чтобы чтение консоли не блокировало асинхронный цикл
        user_input = await loop.run_in_executor(None, sys.stdin.readline)
        user_input = user_input.strip()

        if user_input:
            if user_input.lower() == 'exit':
                print("Закрытие соединения...")
                await websocket.close()
                break
            try:
                await websocket.send(user_input)
            except websockets.exceptions.ConnectionClosed:
                break

async def main():
    # Запрос адреса при старте
    endpoint = "ws://localhost:8765/" + input("ID: ").strip()

    if not endpoint:
        print("Ошибка: URI не может быть пустым.")
        return

    print(f"Подключение к {endpoint}...")
    try:
        async with websockets.connect(endpoint) as websocket:
            print("Успешно подключено! Для выхода введите 'exit'.\n")
            print("> ", end="", flush=True)

            # Запускаем две задачи параллельно: прием и отправку
            await asyncio.gather(
                receive_messages(websocket),
                send_messages(websocket)
            )
    except Exception as e:
        print(f"Ошибка подключения: {e}")

if __name__ == "__main__":
    try:
        asyncio.run(main())
    except KeyboardInterrupt:
        print("\nПрограмма принудительно завершена.")
