import json
from urllib import request, parse

token = "7929712303:AAGdYPHSzF7qJuE7Qo4yhjPq344V_vhY3Rs"
chat_id = "8783996166"
text = "Test réussi depuis Python 🚀"

params = parse.urlencode({
    "chat_id": chat_id,
    "text": text
})

url = f"https://api.telegram.org/bot{token}/sendMessage?{params}"

with request.urlopen(url) as resp:
    data = json.loads(resp.read().decode("utf-8"))

print(json.dumps(data, indent=2, ensure_ascii=False))