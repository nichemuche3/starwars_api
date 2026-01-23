import aiohttp
import asyncio
import time
import logging
from typing import Dict, List, Optional
from database import db

# Настройка логирования
logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(levelname)s - %(message)s',
    datefmt='%Y-%m-%d %H:%M:%S'
)
logger = logging.getLogger(__name__)

class SWAPILoader:
    BASE_URL = "https://www.swapi.tech/api/people"
    
    def __init__(self, concurrency: int = 8, batch_size: int = 15):
        self.concurrency = concurrency
        self.batch_size = batch_size
        self.buffer: List[Dict] = []
        self.cache: Dict[str, str] = {}
        self.success_count = 0
        self.error_count = 0
        
    async def fetch_entity_name(self, session: aiohttp.ClientSession, url: str) -> str:
        if not url:
            return ""
        
        if url in self.cache:
            return self.cache[url]
        
        try:
            timeout = aiohttp.ClientTimeout(total=60, connect=10, sock_read=50)
            
            logger.debug(f"Запрос к связанному ресурсу: {url}")
            start_time = time.time()
            
            async with session.get(url, timeout=timeout) as response:
                response_time = time.time() - start_time
                
                if response.status == 200:
                    data = await response.json()
                    
                    # SWAPI.tech структура
                    if 'result' in data and 'properties' in data['result']:
                        props = data['result']['properties']
                        name = props.get('title', props.get('name', ''))
                        
                        if name:
                            self.cache[url] = name
                            logger.debug(f"Успешный ответ от {url}: {name} (время: {response_time:.2f}с)")
                            return name
                        else:
                            logger.warning(f"Пустое название в ответе от {url}")
                    else:
                        logger.warning(f"Неверная структура ответа от {url}")
                
                elif response.status == 404:
                    logger.warning(f"Ресурс не найден: {url}")
                elif response.status == 429:
                    logger.warning(f"Привышение запросов: {url}")
                else:
                    logger.warning(f"HTTP ошибка {response.status} при запросе: {url}")
        
        except asyncio.TimeoutError:
            logger.error(f"Таймаут при запросе к {url} (превышено время ожидания 60 секунд)")
        except aiohttp.ClientError as e:
            logger.error(f"Сетевая ошибка при запросе к {url}: {str(e)}")
        except Exception as e:
            logger.error(f"Неожиданная ошибка при запросе к {url}: {str(e)}")
        
        self.cache[url] = ""
        return ""
    
    async def fetch_character_data(self, session: aiohttp.ClientSession, 
                                  char_id: int) -> Optional[Dict]:
        """Загрузить данные одного персонажа"""
        url = f"{self.BASE_URL}/{char_id}"
        
        logger.info(f"Начало загрузки персонажа ID: {char_id}")
        
        try:
            timeout = aiohttp.ClientTimeout(total=70, connect=10, sock_read=50)
            
            start_time = time.time()
            
            async with session.get(url, timeout=timeout) as response:
                response_time = time.time() - start_time
                
                if response.status == 200:
                    data = await response.json()
                    
                    if data.get('message') == 'ok':
                        props = data['result']['properties']
                        
                        logger.info(f"Успешно загружен персонаж {char_id}: {props.get('name', 'Unknown')} (время: {response_time:.2f}с)")
                        
                        character = {
                            'id': char_id,
                            'name': props.get('name', ''),
                            'birth_year': props.get('birth_year', ''),
                            'eye_color': props.get('eye_color', ''),
                            'gender': props.get('gender', ''),
                            'hair_color': props.get('hair_color', ''),
                            'mass': props.get('mass', ''),
                            'skin_color': props.get('skin_color', ''),
                            'homeworld': '',
                            'films': '',
                            'species': '',
                            'starships': '',
                            'vehicles': '',
                        }       
                        urls_to_fetch = []
                        
                        homeworld_url = props.get('homeworld', '')
                        if homeworld_url:
                            urls_to_fetch.append(('homeworld', homeworld_url))
                        
                        films_urls = props.get('films', [])
                        for film_url in films_urls:
                            urls_to_fetch.append(('film', film_url))
                        
                        species_urls = props.get('species', [])
                        for species_url in species_urls:
                            urls_to_fetch.append(('species', species_url))
                        
                        starships_urls = props.get('starships', [])
                        for starship_url in starships_urls:
                            urls_to_fetch.append(('starship', starship_url))
                        
                        vehicles_urls = props.get('vehicles', [])
                        for vehicle_url in vehicles_urls:
                            urls_to_fetch.append(('vehicle', vehicle_url))
                        
                        if urls_to_fetch:
                            logger.debug(f"Персонаж {char_id}: загрузка {len(urls_to_fetch)} связанных ресурсов")
                            
                            tasks = []
                            for _, url in urls_to_fetch:
                                tasks.append(self.fetch_entity_name(session, url))
                            
                            results = await asyncio.gather(*tasks, return_exceptions=True)
                            
                            films = []
                            species = []
                            starships = []
                            vehicles = []
                            
                            for i, (entity_type, url) in enumerate(urls_to_fetch):
                                result = results[i]
                                
                                if isinstance(result, Exception):
                                    logger.warning(f"Персонаж {char_id}: ошибка при загрузке {entity_type} ({url}): {str(result)}")
                                elif isinstance(result, str) and result:
                                    if entity_type == 'homeworld':
                                        character['homeworld'] = result
                                        logger.debug(f"Персонаж {char_id}: родная планета - {result}")
                                    elif entity_type == 'film':
                                        films.append(result)
                                    elif entity_type == 'species':
                                        species.append(result)
                                    elif entity_type == 'starship':
                                        starships.append(result)
                                    elif entity_type == 'vehicle':
                                        vehicles.append(result)
                            
                            character['films'] = ", ".join(films)
                            character['species'] = ", ".join(species)
                            character['starships'] = ", ".join(starships)
                            character['vehicles'] = ", ".join(vehicles)
                            
                            if films:
                                logger.debug(f"Персонаж {char_id}: фильмы - {character['films']}")
                        
                        return character
                    else:
                        logger.warning(f"Персонаж {char_id}: некорректный ответ API - {data.get('message')}")
                
                elif response.status == 429:
                    logger.warning(f"Персонаж {char_id}: превышен лимит запросов. Ожидание 5 секунд...")
                    await asyncio.sleep(5)
                    return await self.fetch_character_data(session, char_id)
                
                elif response.status == 404:
                    logger.info(f"Персонаж {char_id} не найден (404)")
                else:
                    logger.error(f"Персонаж {char_id}: HTTP ошибка {response.status}")
        
        except asyncio.TimeoutError:
            logger.error(f"Персонаж {char_id}: таймаут при загрузке (превышено время ожидания 60 секунд)")
        except aiohttp.ClientError as e:
            logger.error(f"Персонаж {char_id}: сетевая ошибка - {str(e)}")
        except Exception as e:
            logger.error(f"Персонаж {char_id}: неожиданная ошибка - {str(e)}")
        
        return None
    
    async def save_buffer(self, force: bool = False):
        if not self.buffer:
            return 0
        
        if force or len(self.buffer) >= self.batch_size:
            try:
                saved = await db.insert_batch(self.buffer)
                logger.info(f"Сохранено {saved} персонажей в базу данных")
                self.buffer.clear()
                return saved
            except Exception as e:
                logger.error(f"Ошибка сохранения в базу данных: {str(e)}")
                return 0
        
        return 0
    
    async def worker(self, session: aiohttp.ClientSession, 
                    queue: asyncio.Queue, progress_dict: dict):
        while True:
            char_id = await queue.get()
            if char_id is None:
                break
            
            try:
                character = await self.fetch_character_data(session, char_id)
                if character and character['name']:
                    self.buffer.append(character)
                    self.success_count += 1
                    
                    await self.save_buffer()
                else:
                    self.error_count += 1
                
                progress_dict['processed'] += 1
                current = progress_dict['processed']
                total = progress_dict['total']
                
                if current % 10 == 0 or current == total:
                    success_rate = (self.success_count / current * 100) if current > 0 else 0
                    logger.info(f"Прогресс: {current}/{total} | Успешно: {self.success_count} | Ошибок: {self.error_count} | Успешность: {success_rate:.1f}%")
            
            except Exception as e:
                logger.error(f"Ошибка воркера {char_id}: {str(e)}")
                self.error_count += 1
                progress_dict['processed'] += 1
            
            finally:
                queue.task_done()
    
    async def get_total_characters(self, session: aiohttp.ClientSession) -> int:
        try:
            async with session.get(self.BASE_URL) as response:
                if response.status == 200:
                    data = await response.json()
                    total = data.get('total_records', 0)
                    
                    if total > 0:
                        logger.info(f"API сообщает о {total} персонажах")
                        return total
                    else:
                        logger.warning("API не вернул количество персонажей, используется значение по умолчанию: 82")
                        return 82
                else:
                    logger.warning(f"HTTP {response.status} при получении количества персонажей")
                    return 82
        except Exception as e:
            logger.error(f"Ошибка при получении количества персонажей: {str(e)}")
            return 82
    
    async def load_all_characters(self) -> int:
        logger.info("=" * 80)
        logger.info("Начало загрузки персонажей Star Wars")
        logger.info("=" * 80)
        
        start_time = time.time()
        
        connector = aiohttp.TCPConnector(limit=30, ttl_dns_cache=300)
        
        async with aiohttp.ClientSession(connector=connector) as session:
            logger.info("Получение общего количества персонажей...")
            total_chars = await self.get_total_characters(session)
            logger.info(f"Всего персонажей для загрузки: {total_chars}")
            
            self.success_count = 0
            self.error_count = 0
            
            progress = {'processed': 0, 'total': total_chars}
            
            queue = asyncio.Queue()
            for char_id in range(1, total_chars + 1):
                await queue.put(char_id)
            
            logger.info(f"Запуск {self.concurrency} воркеров...")
            logger.info("-" * 80)
            
            workers = []
            for i in range(self.concurrency):
                worker = asyncio.create_task(self.worker(session, queue, progress))
                workers.append(worker)
                await asyncio.sleep(0.1) 
            
            await queue.join()
            
            for _ in range(self.concurrency):
                await queue.put(None)            
            await asyncio.gather(*workers, return_exceptions=True)           
            await self.save_buffer(force=True)
        elapsed = time.time() - start_time
        total_in_db = await db.get_count()        
        logger.info("=" * 80)
        logger.info("ЗАГРУЗКА ЗАВЕРШЕНА")
        logger.info("=" * 80)
        logger.info(f"Общее время выполнения: {elapsed:.1f} секунд")
        logger.info(f"Персонажей обработано: {progress['total']}")
        logger.info(f"Успешно загружено: {self.success_count}")
        logger.info(f"Ошибок/пропущено: {self.error_count}")
        logger.info(f"Сохранено в базу данных: {total_in_db}")
        
        if elapsed > 0:
            speed = progress['total'] / elapsed
            logger.info(f"Скорость обработки: {speed:.1f} записей/сек")
        
        if progress['total'] > 0:
            success_rate = (self.success_count / progress['total']) * 100
            logger.info(f"Процент успешной загрузки: {success_rate:.1f}%")
        
        logger.info(f"Размер кэша: {len(self.cache)} записей")
        logger.info("=" * 80)
        
        return total_in_db

async def main():
    print("\n" + "=" * 80)
    print("Загрузчик данных Star Wars")
    print("Загрузка персонажей с полной трансформацией данных")
    print("=" * 80 + "\n") 
    print("Подключение к PostgreSQL...")
    if not await db.connect():
        print("ОШИБКА: Не удалось подключиться к базе данных")
        print("\nУбедитесь, что:")
        print("1. PostgreSQL запущен на localhost:5432")
        print("2. База данных 'starwars_db' существует")
        print("3. Пользователь 'postgres' имеет пароль '1234'")
        return
    
    print("Подключение к базе данных установлено\n")
    loader = SWAPILoader(concurrency=8, batch_size=15)
    try:
        loaded_count = await loader.load_all_characters()
        
        if loaded_count > 0:
            print(f"\nУспешно загружено {loaded_count} персонажей")
        else:
            print("\nНе удалось загрузить данные")
    
    except KeyboardInterrupt:
        logger.info("Загрузка прервана пользователем")
    except Exception as e:
        logger.error(f"КРИТИЧЕСКАЯ ОШИБКА: {str(e)}")
        import traceback
        traceback.print_exc()
    
    finally:
        await db.close()
        print("\nПроцесс завершен")

if __name__ == "__main__":
    asyncio.run(main())