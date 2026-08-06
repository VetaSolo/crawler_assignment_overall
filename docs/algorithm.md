# Алгоритм краулера (Дни 1–7)

## Поток Дня 7

```
CLI / AdvancedCrawler.from_config
   ├── load YAML/JSON config
   ├── setup rotating file + console logs
   ├── build storage (JSONL / CSV / SQLite)
   ├── optional SitemapParser → seed URLs
   └── AsyncCrawler.crawl(...)
         ├── queue + workers + filters + depth
         ├── rate limit + robots + retries
         ├── parse HTML
         ├── persist page
         └── progress bar (%% / p/s / ETA)
   └── CrawlerStats → JSON + HTML report
```

## Компоненты

| Модуль | Назначение |
|--------|------------|
| `AsyncCrawler` | ядро дней 1–6 |
| `AdvancedCrawler` | фасад: конфиг, sitemap, stats, отчёты |
| `SitemapParser` | urlset + sitemapindex (рекурсия) |
| `CrawlerStats` | метрики + export |
| `cli.py` / `crawler.py` | argparse CLI |

## Производительность

Параллельный `asyncio.gather` перекрывает I/O-ожидание.  
Семафоры и rate limit ограничивают нагрузку на сайты.  
Batch/buffer в storage снижает стоимость записи.
