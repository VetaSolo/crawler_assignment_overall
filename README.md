# crawler_assignment_overall

Полнофункциональный асинхронный веб-краулер на Python (`asyncio` + `aiohttp`).  
Реализованы **Дни 1–7**.

## Быстрый старт

```bash
cd crawler_assignment_overall
python -m venv .venv
.\.venv\Scripts\activate
pip install -r requirements.txt

# CLI
python crawler.py --urls https://example.com --max-pages 20 --output output/report.json

# или через конфиг
python crawler.py --config config.yaml
```

## Структура

```
crawler.py              # CLI entry -> src.main.cli_main
config.yaml             # example config
src/
  __init__.py
  main.py               # AsyncCrawler, AdvancedCrawler, CLI (days 1-7)
  models.py             # FetchResult, errors, stats dataclasses
  utils.py              # URLFilter, config, helpers
tests/
docs/algorithm.md
output/                 # crawl results
logs/                   # logs
```

## CLI

| Флаг | Описание |
|------|----------|
| `--urls` | Стартовые URL |
| `--sitemap` | URL sitemap.xml |
| `--max-pages` | Лимит страниц |
| `--max-depth` | Глубина обхода |
| `--output` | JSON-отчёт краула |
| `--html-report` | HTML-статистика |
| `--config` | YAML/JSON конфиг |
| `--respect-robots` / `--no-respect-robots` | robots.txt |
| `--rate-limit` | Запросов в секунду |
| `--max-concurrent` | Параллельность |
| `--log-file` / `--log-level` | Логирование |

## API

```python
import asyncio
from main import AdvancedCrawler

async def main():
    crawler = AdvancedCrawler.from_config("config.yaml")
    await crawler.crawl()
    stats = crawler.get_stats()
    print(stats["total_pages"], stats["successful"], stats["failed"])
    await crawler.export_to_html_report("output/report.html")
    await crawler.close()

asyncio.run(main())
```

Запуск с `PYTHONPATH=src` (или из `src/`).

## Конфигурация

См. `config.yaml`: start_urls, sitemaps, max_pages/depth, concurrency, rate limit,  
filters, retries, storage (json/csv/sqlite), logging.

## Возможности по дням

1. Асинхронный HTTP + пул + ошибки  
2. Парсинг HTML  
3. Очередь, глубина, фильтры, `crawl()`  
4. Rate limit + robots.txt  
5. Retries + circuit breaker  
6. JSON / CSV / SQLite  
7. Sitemap, stats, CLI, конфиг, HTML-отчёт  

## Тесты

```bash
pytest tests -v
pytest tests -v -m "not network"
```
