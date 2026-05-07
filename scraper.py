import requests
from bs4 import BeautifulSoup
from datetime import datetime

def get_articles():
    url = "https://www.hespress.com/"
    r = requests.get(url)
    soup = BeautifulSoup(r.text, "html.parser")

    articles = []

    for a in soup.find_all("a")[:10]:
        title = a.get_text(strip=True)
        link = a.get("href")

        if title:
            articles.append({
                "title": title,
                "content": title,
                "source": "hespress",
                "url": link,
                "date": datetime.now().isoformat()
            })

    return articles

if __name__ == "__main__":
    print(get_articles())