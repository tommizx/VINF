# Goodreads Book Search

## Setup

```powershell
python -m venv .venv
.\.venv\Scripts\Activate.ps1
pip install -r requirements.txt
python -m playwright install firefox
```

## Collect and extract books

In `main.py`, uncomment the step you want to run and comment out the other:

```python
crawl(max_pages=3000)  # download HTML pages into html/
# extract_books()      # extract records into books.jsonl
```

Then run:

```powershell
python main.py
```

Run the extractor after crawling. Both steps can be resumed: the crawler keeps its queue and visited URLs, and the extractor skips pages it has already written to `books.jsonl`.

## Build and search

```powershell
python indexer.py build
python indexer.py search "fantasy dragons" --method classic
python indexer.py search "artificial intelligence" --method smoothed
```

The index is saved to `search_index.json`. Search supports `classic` and `smoothed` IDF methods; `--top 20` changes the number of results.

## Build and search with PyLucene

`pylucene_indexer.py` is a separate backend. Docker runs it with the
`coady/pylucene:10.0.0` image, so PyLucene and its Java runtime do not need to be
installed in your local Python environment. Docker Desktop must be running.
The first run downloads the image. The project directory is mounted into the
container; the source corpus is read from
`spark_output/books_search_wiki_clean.jsonl` and the index is saved to
`pylucene_index/` on your computer.

```shell
docker compose run --rm pylucene build
docker compose run --rm pylucene search "fantasy AND dragons"
docker compose run --rm pylucene search '"dark matter"'
docker compose run --rm pylucene search "tolkien~1"
docker compose run --rm pylucene search "fantasy AND year:[2000 TO 2010]"
```

The PyLucene query parser supports Boolean `AND`/`OR` expressions and quoted
phrases. Fuzzy terms use Lucene's `~` suffix. Year filters use the numeric
field and support an exact year (`year:2000`) or an inclusive/exclusive range
(`[2000 TO 2010]`, `{2000 TO 2010}`). Searchable text includes the Goodreads
fields (title, authors, description, genres, series, language, format, and
ISBN) plus curated Wikipedia fields (genres, categories, publisher, editor,
series, series number, followed-by titles, awards, and adaptations). The full
source record is stored with each Lucene document for displaying results.

## Join Goodreads records to Wikipedia with Spark

The Spark pipeline reads the existing `books.jsonl` records and the current
English Wikipedia articles dump. It extracts page categories, a candidate
publication year, and selected book infobox values, including authors. It
matches normalized titles, Wikipedia redirects, parenthetical title variants,
and selected Goodreads subtitle or shortened-title forms. It then chooses at
most one supported Wikipedia page per Goodreads book and writes a single
one-record-per-book JSON Lines corpus plus a report. No search index is built
by this step.

Install a compatible Java runtime (Java 17, 21, or 25), then install Python
dependencies with `pip install -r requirements.txt`. PySpark runs locally on
all available CPU cores; no separate Spark cluster is required for this setup.

```powershell
python spark_pipeline.py --preflight-only
python spark_pipeline.py --wiki-dump "$env:USERPROFILE\Downloads\enwiki-latest-pages-articles-multistream.xml.bz2"
```

The preflight-only command checks the local XML reader, title matching,
infobox extraction, and JSON write/commit using a small synthetic page. A full
run repeats this check before scanning the dump and stops immediately if it fails.
It does not scan or modify the Wikipedia dump. On Windows, the JSON write
check needs `HADOOP_HOME` set to a Hadoop 3.5.0 installation with a compatible
`hadoop.dll` and `winutils.exe` in its `bin` directory. Configure that if the
preflight reports that Hadoop cannot find `winutils.exe` or its native access
function.

Example:
```powershell
$env:HADOOP_HOME = "C:\hadoop-3.5.0"
$env:PATH = "$env:HADOOP_HOME\bin;$env:PATH"
```

The dump stays compressed. The joined corpus is written to
`spark_output/books_search_wiki.jsonl`; its summary counts and field coverage
are written to `spark_output/report.json`. The corpus keeps every Goodreads
record, records the match status and candidate titles, and adds the selected
Wikipedia fields. Run the cleanup step before using those fields in search:

```powershell
python clean_wiki_matches.py
```

This reads the existing Spark corpus without scanning the Wikipedia dump
again. It writes a strict corpus to
`spark_output/books_search_wiki_clean.jsonl` and a cleanup report to
`spark_output/books_search_wiki_clean_report.json`. The original Spark output
is kept intact. A page is retained only with a matching Goodreads/Wikipedia
author, a single title candidate, and an exact canonical title or an exact
title with a `(book)`, `(novel)`, or `(novella)` suffix. Redirect aliases and
shortened or subtitle matches stay unverified; categories and genres cannot
establish identity. Index creation remains a separate, later step.
