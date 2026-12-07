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
`spark_output/books_search_wiki.jsonl` and the index is saved to
`pylucene_index/` on your computer.

```shell
docker compose run --rm pylucene build
docker compose run --rm pylucene search "fantasy AND dragons"
docker compose run --rm pylucene search '"dark matter"'
docker compose run --rm pylucene search "tolkien~1"
docker compose run --rm pylucene search "fantasy AND year:[2000 TO 2010]"
docker compose run --rm pylucene search "isbn:978-0063381032"
docker compose run --rm pylucene search "fantasy AND rating:[4.0 TO 5.0] AND rating_count:[10000 TO *]"
```

The PyLucene query parser supports Boolean `AND`/`OR` expressions and quoted
phrases. Fuzzy terms use Lucene's `~` suffix. Year filters use the numeric
field and support an exact year (`year:2000`) or an inclusive/exclusive range
(`[2000 TO 2010]`, `{2000 TO 2010}`). Searchable text includes the Goodreads
fields (title, authors, description, genres, series, language, format, and
ISBN) plus curated Wikipedia fields (genres, categories, publisher, editor,
series, series number, followed-by titles, awards, adaptations, and plot). The
ISBN remains searchable as text and is also indexed as an exact identifier
after removing separators; use `isbn:978-0063381032` for an exact ISBN filter.
The Goodreads `rating` and `rating_count` fields use numeric point indexes and
support exact or inclusive range filters, such as `rating:[4.0 TO 5.0]` and
`rating_count:[10000 TO *]`. The full source record is stored with each Lucene
document for displaying results.

## Join Goodreads records to Wikipedia with Spark

Run the pipeline with the compressed English Wikipedia articles dump. It
scans the dump once, narrows namespace-zero pages to exact normalized
Goodreads title candidates, then checks those candidates for book-related
categories and extracts selected infobox fields and the Plot section. It keeps
every Goodreads record; records without a match have null Wikipedia fields.
Wikipedia redirects, shortened titles, and subtitle guesses are not used.

```powershell
python spark_pipeline.py --preflight-only
python spark_pipeline.py --wiki-dump "$env:USERPROFILE\Downloads\enwiki-latest-pages-articles-multistream.xml.bz2"
```

The preflight checks Goodreads-title filtering, category filtering, field
extraction, exact-title joining, and a small Spark JSON write/read using a
synthetic sample. It does not read the Wikipedia dump.

The result is written to `spark_output/books_search_wiki.jsonl`, which is also
the default input for the PyLucene indexer. Category names vary, so the
book-category filter includes common terms such as books, novels, novellas,
biographies, and memoirs; it can miss pages that use unusual categories or
retain an occasional non-book page. Search and inspect the filtered matches
before drawing conclusions from the Wikipedia data.
