import aiohttp
import asyncio
import time
from typing import Dict, List
from database import db

class Loader:
    BASE_URL = "https://www.swapi.tech/api/people"
    
    def __init__(self, batch_size=50, concurrency=20):
        self.batch_size = batch_size
        self.concurrency = concurrency
        self.buffer: List[Dict] = []
    
    async def fetch_character(self, session, char_id: int) -> Dict:
        url = f"{self.BASE_URL}/{char_id}"
        try:
            async with session.get(url, timeout=30) as resp:
                if resp.status == 200:
                    data = await resp.json()
                    if data.get('message') == 'ok':
                        props = data['result']['properties']
                        return {
                            'id': char_id,
                            'name': props.get('name', ''),
                            'birth_year': props.get('birth_year', ''),
                            'eye_color': props.get('eye_color', ''),
                            'gender': props.get('gender', ''),
                            'hair_color': props.get('hair_color', ''),
                            'homeworld': props.get('homeworld', ''),
                            'mass': props.get('mass', ''),
                            'skin_color': props.get('skin_color', '')
                        }
        except Exception:
            pass
        return None
    
    async def save_buffer(self):
        if self.buffer:
            saved = await db.insert_batch(self.buffer)
            print(f"Сохранено: {saved} записей")
            self.buffer.clear()
            return saved
        return 0
    
    async def worker(self, session, queue, semaphore):
        while True:
            try:
                char_id = await queue.get()
                if char_id is None:
                    break
                
                async with semaphore:
                    char = await self.fetch_character(session, char_id)
                    if char:
                        self.buffer.append(char)
                        
                        if len(self.buffer) >= self.batch_size:
                            await self.save_buffer()
                
            finally:
                queue.task_done()
    
    async def load_all(self):
        print("Подключение к БД...")
        if not await db.connect():
            print("Ошибка подключения к БД")
            return 0
        
        print("Определение количества персонажей...")
        async with aiohttp.ClientSession() as session:
            async with session.get(self.BASE_URL) as resp:
                data = await resp.json()
                total = data.get('total_records', 83) 
            
            print(f"Найдено персонажей: {total}")
            print(f"Начинаем загрузку (пакет: {self.batch_size}, потоков: {self.concurrency})...")
            
            queue = asyncio.Queue()
            for char_id in range(1, total + 1):
                await queue.put(char_id)
            
            
            semaphore = asyncio.Semaphore(self.concurrency)
            workers = [
                asyncio.create_task(self.worker(session, queue, semaphore))
                for _ in range(self.concurrency)
            ]
            
            
            for _ in range(self.concurrency):
                await queue.put(None)
            
            await queue.join()
            
            for w in workers:
                w.cancel()
        
        if self.buffer:
            await self.save_buffer()
        
        total_in_db = await db.get_count()
        print(f"\nИтого в базе: {total_in_db} записей")
        
        await db.close()
        return total_in_db

async def main():
    start = time.time()
    
    loader = Loader(batch_size=50, concurrency=20)
    loaded = await loader.load_all()
    
    elapsed = time.time() - start
    print(f"\nВремя выполнения: {elapsed:.1f} секунд")
    print(f"Скорость: {loaded/elapsed:.1f} записей/сек")

if __name__ == "__main__":
    asyncio.run(main())