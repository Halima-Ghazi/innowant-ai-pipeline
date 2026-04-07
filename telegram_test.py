import json
from urllib import request

token = "7929712303:AAGdYPHSzF7qJuE7Qo4yhjPq344V_vhY3Rs"

url = f"https://api.telegram.org/bot{token}/getUpdates"

with request.urlopen(url) as resp:
    data = json.loads(resp.read().decode("utf-8"))

print(json.dumps(data, indent=2, ensure_ascii=False))