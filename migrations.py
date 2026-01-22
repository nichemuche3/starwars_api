import asyncio
from database import db

async def main():
    print("Создание таблиц в PostgreSQL...")
    
    if not await db.connect():
        print("Ошибка подключения к БД")
        return
    
    try:
        await db.create_tables()
        count = await db.get_count()
        print(f"Готово! Таблица создана.")
    finally:
        await db.close()

if __name__ == "__main__":
    asyncio.run(main())