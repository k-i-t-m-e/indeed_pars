import requests
import os
from dotenv import load_dotenv

load_dotenv()

url = "https://jsearch.p.rapidapi.com/search"
querystring = {"query": "data entry"}
headers = {
    "X-RapidAPI-Key": os.getenv("RAPIDAPI_KEY"),
    "X-RapidAPI-Host": "jsearch.p.rapidapi.com"
}

print(f"Отправляем запрос с ключом: {os.getenv('RAPIDAPI_KEY')[:5]}...")

response = requests.get(url, headers=headers, params=querystring)
print("Статус-код:", response.status_code)
print("Ответ сервера:", response.text[:200]) # Выведет начало ответа