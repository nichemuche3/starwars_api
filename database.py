import asyncpg
import asyncio
from typing import Dict, Any, List

class Database:
    def __init__(self):
        self.pool = None
    
    async def connect(self):
        try:
            self.pool = await asyncpg.create_pool(
                database='starwars_db',
                user='postgres',
                password='1234',
                host='localhost',
                port=5432,
                min_size=5,
                max_size=20
            )
            return True
        except Exception as e:
            print(f"Ошибка подключения к БД: {e}")
            return False
    
    async def close(self):
        """Закрыть подключение"""
        if self.pool:
            await self.pool.close()
    
    async def create_tables(self):
        sql = """
        CREATE TABLE IF NOT EXISTS characters (
            id INTEGER PRIMARY KEY,
            name VARCHAR(255),
            birth_year VARCHAR(50),
            eye_color VARCHAR(50),
            gender VARCHAR(50),
            hair_color VARCHAR(50),
            homeworld TEXT,
            mass VARCHAR(50),
            skin_color VARCHAR(50)
        )
        """
        async with self.pool.acquire() as conn:
            await conn.execute(sql)
    
    async def insert_batch(self, characters: List[Dict]):
        if not characters:
            return 0
        
        sql = """
        INSERT INTO characters 
        (id, name, birth_year, eye_color, gender, hair_color, homeworld, mass, skin_color)
        VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9)
        ON CONFLICT (id) DO UPDATE SET
            name = EXCLUDED.name,
            birth_year = EXCLUDED.birth_year,
            eye_color = EXCLUDED.eye_color,
            gender = EXCLUDED.gender,
            hair_color = EXCLUDED.hair_color,
            homeworld = EXCLUDED.homeworld,
            mass = EXCLUDED.mass,
            skin_color = EXCLUDED.skin_color
        """
        
        records = [
            (
                c['id'], c['name'], c['birth_year'], c['eye_color'],
                c['gender'], c['hair_color'], c['homeworld'], 
                c['mass'], c['skin_color']
            )
            for c in characters
        ]
        
        async with self.pool.acquire() as conn:
            await conn.executemany(sql, records)
        
        return len(characters)
    
    async def get_count(self) -> int:
        async with self.pool.acquire() as conn:
            result = await conn.fetchval("SELECT COUNT(*) FROM characters")
            return result or 0

db = Database()